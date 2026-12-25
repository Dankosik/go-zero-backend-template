package pressure

import (
	"context"
	"errors"
	"math"
	"os"
	"sync"
	"time"

	"example.com/backend/internal/platform/postgres"
)

type policy struct {
	ProbeFile, StatusFile                          string
	IntervalMS, FreshMS, MaxAgeMS                  int64
	ReserveBytes, MarginBytes                      int64
	MaxWALBytes, WALMarginBytes                    int64
	CloseBacklog, ReopenBacklog                    int
	Replicas, OtherConnections, ReserveConnections int32
}

func (p policy) valid() bool {
	return p.ProbeFile != "" && p.ProbeFile != p.StatusFile &&
		p.IntervalMS > 0 && p.IntervalMS < p.FreshMS && p.FreshMS < p.MaxAgeMS &&
		p.MaxAgeMS <= math.MaxInt64/int64(time.Millisecond) &&
		p.ReserveBytes > 0 && p.MarginBytes > 0 && p.MarginBytes <= math.MaxInt64/2 &&
		p.WALMarginBytes > 0 && p.WALMarginBytes < p.MaxWALBytes/2 &&
		p.ReopenBacklog >= 0 && p.ReopenBacklog < p.CloseBacklog &&
		p.Replicas > 0 && p.OtherConnections > 0 && p.ReserveConnections > 0
}

type status struct {
	sample
	Reason                           string
	Limit, Remaining, Active         int
	Rejected, ProbeErrors, WALAlerts int64
	ProjectedConnections             int64
	WALGrowthBytes, DiskLossBytes    int64
}

type Gate struct {
	mu       sync.Mutex
	policy   policy
	maxLimit int
	closedAt time.Time
	status   status
	cancel   context.CancelFunc
	done     chan struct{}
}

func Start(ctx context.Context, cfg postgres.Config, maxConcurrent int) (*Gate, error) {
	g := &Gate{maxLimit: max(1, min(int(cfg.MaxConns), maxConcurrent)-1)}
	path := os.Getenv("ORDERS_PRESSURE_CONFIG")
	if path == "" {
		g.status.Limit = g.maxLimit
		return g, nil
	}
	if !read(path, &g.policy) || !g.policy.valid() {
		return nil, errors.New("pressure_config")
	}
	p := g.policy
	g.status.ProjectedConnections = int64(p.Replicas)*(int64(cfg.MaxConns)+1) + int64(p.OtherConnections) + int64(p.ReserveConnections)
	cfg.MaxConns = 1
	pool, err := postgres.NewPool(ctx, "orders", cfg)
	if err != nil {
		return nil, err
	}
	lifetime, cancel := context.WithCancel(context.WithoutCancel(ctx))
	g.cancel, g.done = cancel, make(chan struct{})
	go g.watch(lifetime, pool)
	return g, nil
}

func (g *Gate) Close() {
	g.mu.Lock()
	g.status.Limit = 0
	g.status.Reason = "stopped"
	g.mu.Unlock()
	if g.cancel != nil {
		g.cancel()
		<-g.done
	}
}

func (g *Gate) Allow() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := &g.status
	if !g.permit() || s.Active >= s.Limit || (g.policy.FreshMS > 0 && s.Remaining <= 0) {
		s.Rejected++
		return false
	}
	s.Active++
	if g.policy.FreshMS > 0 {
		s.Remaining--
	}
	return true
}

func (g *Gate) Release() {
	g.mu.Lock()
	g.status.Active--
	g.mu.Unlock()
}

func (g *Gate) PermitCommit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.permit() {
		g.status.Rejected++
		return false
	}
	return true
}

func (g *Gate) permit() bool {
	if g.status.Limit > 0 && g.policy.FreshMS > 0 {
		now := time.Now()
		if !g.status.fresh(now, g.policy.FreshMS) {
			g.status.Reason = "stale"
			g.status.Limit, g.status.Remaining = 0, 0
			g.closedAt = now
		}
	}
	return g.status.Limit > 0
}

func (g *Gate) observe(now time.Time, next sample, fault string) status {
	g.mu.Lock()
	defer g.mu.Unlock()
	s, p := &g.status, g.policy
	if s.Reason == "stopped" {
		return *s
	}
	if fault != "" {
		s.Reason = fault
		s.ProbeErrors++
		s.Limit, s.Remaining = 0, 0
		g.closedAt = now
		return *s
	}
	prev := s.sample
	s.sample = next
	s.WALGrowthBytes, s.DiskLossBytes = 0, 0
	if prev.LSNBytes > 0 && next.LSNBytes > 0 {
		s.WALGrowthBytes = next.LSNBytes - prev.LSNBytes
	}
	if prev.FreeBytes > 0 && next.FreeBytes > 0 {
		s.DiskLossBytes = max(prev.FreeBytes-next.FreeBytes, 0)
	}

	age := max(s.OldestMS, s.OverdueMS)
	diskRoom, walRoom := s.FreeBytes-p.ReserveBytes, p.MaxWALBytes-s.WALBytes
	switch {
	case !s.fresh(now, p.FreshMS):
		s.Reason = "stale"
		s.ProbeErrors++
	case s.ProjectedConnections > int64(s.UsableConnections) || s.Sessions+int(p.ReserveConnections) >= s.UsableConnections:
		s.Reason = "connections"
	case s.WALGrowthBytes < 0 || s.WALGrowthBytes >= p.WALMarginBytes || walRoom <= p.WALMarginBytes:
		s.Reason = "wal"
		s.WALAlerts++
	case diskRoom <= p.MarginBytes || s.DiskLossBytes >= p.MarginBytes:
		s.Reason = "disk"
	case age >= p.MaxAgeMS:
		s.Reason = "age"
	case s.Pending >= p.CloseBacklog:
		s.Reason = "backlog"
	case g.canRecover(prev, age, diskRoom, walRoom):
		s.Limit = min(s.Limit+1, g.maxLimit)
		s.Reason = "recovering"
		if s.Limit == g.maxLimit {
			s.Reason = "open"
		}
		s.Remaining = s.Limit
		return *s
	case s.Limit > 0:
		s.Reason = "throttled"
		s.Limit, s.Remaining = 1, 1
		return *s
	default:
		s.Reason = "hold"
		return *s
	}
	s.Limit, s.Remaining = 0, 0
	g.closedAt = now
	return *s
}

func (g *Gate) canRecover(prev sample, age, diskRoom, walRoom int64) bool {
	s, p := &g.status, g.policy
	draining := s.Pending == 0 || (s.Pending < prev.Pending && s.Completed > prev.Completed)
	return s.ObservedAt.After(g.closedAt) &&
		age <= p.MaxAgeMS/2 &&
		diskRoom > 2*p.MarginBytes && s.DiskLossBytes <= p.MarginBytes/2 &&
		walRoom > 2*p.WALMarginBytes && s.WALGrowthBytes <= p.WALMarginBytes/2 &&
		s.Pending <= p.ReopenBacklog && draining
}

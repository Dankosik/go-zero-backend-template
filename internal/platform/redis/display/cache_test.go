package display_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/zeromicro/go-zero/core/logx"
	"golang.org/x/time/rate"

	"example.com/backend/internal/platform/redis/display"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/safelog"
)

type card struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type storedEntry struct {
	data    []byte
	ttlMS   int64
	expires time.Time
}

type respServer struct {
	mu                     sync.Mutex
	addr                   string
	ln                     net.Listener
	conns                  map[net.Conn]struct{}
	wg                     sync.WaitGroup
	data                   map[string]storedEntry
	cmds                   []string
	authUser, authPass     string
	getErr, setErr, delErr string
	getDelay               time.Duration
	onGet, onSet           func()
}

func startRespServer(t *testing.T, addr string, tlsCfg *tls.Config) *respServer {
	t.Helper()
	s := &respServer{addr: addr}
	s.start(t, tlsCfg)
	t.Cleanup(s.stop)
	return s
}

func (s *respServer) start(t *testing.T, tlsCfg *tls.Config) {
	t.Helper()
	s.mu.Lock()
	s.data, s.conns = map[string]storedEntry{}, map[net.Conn]struct{}{}
	addr := s.addr
	s.mu.Unlock()
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		t.Fatal(err)
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}
	s.mu.Lock()
	s.ln, s.addr = ln, ln.Addr().String()
	s.mu.Unlock()
	s.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.conns == nil {
				s.mu.Unlock()
				_ = conn.Close()
				return
			}
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Go(func() { s.serveConn(conn) })
		}
	})
}

func (s *respServer) stop() {
	s.mu.Lock()
	ln, conns := s.ln, s.conns
	s.ln, s.conns = nil, nil
	s.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	for conn := range conns {
		_ = conn.Close()
	}
	s.wg.Wait()
}

func (s *respServer) restart(t *testing.T) {
	t.Helper()
	s.stop()
	s.start(t, nil)
}

func readRESPArray(r *bufio.Reader) ([]string, error) {
	readLine := func(prefix byte) (int, error) {
		line, err := r.ReadString('\n')
		if err != nil {
			return 0, err
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if len(line) < 2 || line[0] != prefix {
			return 0, errors.New("invalid resp frame")
		}
		return strconv.Atoi(line[1:])
	}
	n, err := readLine('*')
	if err != nil || n < 1 {
		return nil, errors.New("invalid resp array")
	}
	args := make([]string, n)
	for i := range n {
		size, err := readLine('$')
		if err != nil || size < 0 {
			return nil, errors.New("invalid resp bulk")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:size])
	}
	return args, nil
}

func (s *respServer) authOK(user, pass string) bool {
	s.mu.Lock()
	wantUser, wantPass := s.authUser, s.authPass
	s.mu.Unlock()
	if wantPass == "" {
		return true
	}
	if wantUser == "" {
		return (user == "" || user == "default") && pass == wantPass
	}
	return user == wantUser && pass == wantPass
}

func (s *respServer) serveConn(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	s.mu.Lock()
	authed := s.authPass == ""
	s.mu.Unlock()
	r := bufio.NewReader(conn)
	resp3 := false
	for {
		args, err := readRESPArray(r)
		if err != nil || !s.dispatch(conn, strings.ToUpper(args[0]), args[1:], &authed, &resp3) {
			return
		}
	}
}

func (s *respServer) dispatch(w io.Writer, cmd string, args []string, authed, resp3 *bool) bool {
	const (
		errNoAuth    = "-NOAUTH Authentication required.\r\n"
		errWrongPass = "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
		errExpire    = "-ERR invalid expire time in 'set' command\r\n"
	)
	write := func(raw string) bool { _, err := io.WriteString(w, raw); return err == nil }
	switch cmd {
	case "HELLO":
		for i := 1; i+2 < len(args); i++ {
			if strings.EqualFold(args[i], "AUTH") {
				if !s.authOK(args[i+1], args[i+2]) {
					return write(errWrongPass)
				}
				*authed = true
				break
			}
		}
		if !*authed {
			return write(errNoAuth)
		}
		if len(args) > 0 && args[0] == "3" {
			*resp3 = true
			return write("%0\r\n")
		}
		return write("*0\r\n")
	case "AUTH":
		ok := (len(args) == 1 && s.authOK("", args[0])) || (len(args) == 2 && s.authOK(args[0], args[1]))
		if !ok {
			return write(errWrongPass)
		}
		*authed = true
		return write("+OK\r\n")
	}
	if !*authed {
		return write(errNoAuth)
	}
	switch cmd {
	case "PING":
		return write("+PONG\r\n")
	case "CLIENT":
		return write("+OK\r\n")
	case "GET":
		s.mu.Lock()
		s.cmds = append(s.cmds, "get")
		delay, getErr, hook := s.getDelay, s.getErr, s.onGet
		s.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if hook != nil {
			hook()
		}
		if getErr != "" {
			return write("-" + getErr + "\r\n")
		}
		s.mu.Lock()
		entry, ok := s.data[args[0]]
		if ok && !entry.expires.IsZero() && time.Now().After(entry.expires) {
			delete(s.data, args[0])
			ok = false
		}
		s.mu.Unlock()
		if !ok {
			if *resp3 {
				return write("_\r\n")
			}
			return write("$-1\r\n")
		}
		return write(fmt.Sprintf("$%d\r\n%s\r\n", len(entry.data), entry.data))
	case "SET":
		s.mu.Lock()
		s.cmds = append(s.cmds, "set")
		setErr, hook := s.setErr, s.onSet
		s.mu.Unlock()
		if setErr != "" {
			if hook != nil {
				hook()
			}
			return write("-" + setErr + "\r\n")
		}
		entry := storedEntry{data: []byte(args[1])}
		for i := 2; i+1 < len(args); i += 2 {
			opt := strings.ToUpper(args[i])
			if opt != "PX" && opt != "EX" {
				continue
			}
			v, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil || v <= 0 {
				return write(errExpire)
			}
			if opt == "EX" {
				v *= 1000
			}
			entry.ttlMS, entry.expires = v, time.Now().Add(time.Duration(v)*time.Millisecond)
		}
		s.mu.Lock()
		s.data[args[0]] = entry
		s.mu.Unlock()
		if hook != nil {
			hook()
		}
		return write("+OK\r\n")
	case "DEL":
		s.mu.Lock()
		s.cmds = append(s.cmds, "del")
		delErr := s.delErr
		s.mu.Unlock()
		if delErr != "" {
			return write("-" + delErr + "\r\n")
		}
		removed := 0
		s.mu.Lock()
		for _, k := range args {
			if _, ok := s.data[k]; ok {
				delete(s.data, k)
				removed++
			}
		}
		s.mu.Unlock()
		return write(fmt.Sprintf(":%d\r\n", removed))
	default:
		return write("-ERR unknown command\r\n")
	}
}

func (s *respServer) withGetHook(t *testing.T, getErr string, fn func()) {
	t.Helper()
	s.mu.Lock()
	s.getErr, s.onGet = getErr, fn
	s.mu.Unlock()
	t.Cleanup(func() {
		s.mu.Lock()
		s.getErr, s.onGet = "", nil
		s.mu.Unlock()
	})
}

func (s *respServer) withSetHook(t *testing.T, setErr string, fn func()) {
	t.Helper()
	s.mu.Lock()
	s.setErr, s.onSet = setErr, fn
	s.mu.Unlock()
	t.Cleanup(func() {
		s.mu.Lock()
		s.setErr, s.onSet = "", nil
		s.mu.Unlock()
	})
}

func (s *respServer) setRaw(key string, raw []byte, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = storedEntry{data: bytes.Clone(raw), ttlMS: ttl.Milliseconds(), expires: time.Now().Add(ttl)}
}

func (s *respServer) getEntry(key string) (storedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.data[key]
	return entry, ok
}

func (s *respServer) takeCmds() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.cmds)
	s.cmds = nil
	return out
}

func newTestClientWithAuth(t *testing.T, addr, user, pass string, tlsCfg *tls.Config) *goredis.Client {
	t.Helper()
	logging.Disable()
	client := goredis.NewClient(&goredis.Options{
		Addr:                     addr,
		Username:                 user,
		Password:                 pass,
		TLSConfig:                tlsCfg,
		Protocol:                 3,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		MaxRetries:               -1,
		DialerRetries:            1,
		ContextTimeoutEnabled:    true,
		PoolSize:                 2,
		MaxActiveConns:           2,
		MaxConcurrentDials:       2,
		PipelinePoolSize:         -1,
		PoolTimeout:              15 * time.Millisecond,
		DialTimeout:              100 * time.Millisecond,
		ReadTimeout:              120 * time.Millisecond,
		WriteTimeout:             90 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newTestClient(t *testing.T, addr string, tlsCfg *tls.Config) *goredis.Client {
	t.Helper()
	return newTestClientWithAuth(t, addr, "", "", tlsCfg)
}

func newPipeTestClient(t *testing.T) (*respServer, *goredis.Client) {
	t.Helper()
	s := &respServer{
		data:  map[string]storedEntry{},
		conns: map[net.Conn]struct{}{},
	}
	t.Cleanup(s.stop)
	logging.Disable()
	client := goredis.NewClient(&goredis.Options{
		Addr: "pipe",
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			clientConn, serverConn := net.Pipe()
			s.mu.Lock()
			if s.conns == nil {
				s.mu.Unlock()
				_ = clientConn.Close()
				_ = serverConn.Close()
				return nil, net.ErrClosed
			}
			s.conns[serverConn] = struct{}{}
			s.mu.Unlock()
			s.wg.Go(func() { s.serveConn(serverConn) })
			return clientConn, nil
		},
		Protocol:                 3,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		MaxRetries:               -1,
		DialerRetries:            1,
		ContextTimeoutEnabled:    true,
		PoolSize:                 2,
		MaxActiveConns:           2,
		MaxConcurrentDials:       2,
		PipelinePoolSize:         -1,
		PoolTimeout:              15 * time.Millisecond,
		DialTimeout:              100 * time.Millisecond,
		ReadTimeout:              120 * time.Millisecond,
		WriteTimeout:             90 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	return s, client
}

type outcomeRecorder struct {
	mu       sync.Mutex
	outcomes []string
}

func (r *outcomeRecorder) Write(p []byte) (int, error) {
	var line struct {
		Outcome string `json:"outcome"`
	}
	if json.Unmarshal(p, &line) == nil && line.Outcome != "" {
		r.mu.Lock()
		r.outcomes = append(r.outcomes, line.Outcome)
		r.mu.Unlock()
	}
	return len(p), nil
}

func (r *outcomeRecorder) has(want string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.outcomes, want)
}

func (r *outcomeRecorder) reset() {
	r.mu.Lock()
	r.outcomes = nil
	r.mu.Unlock()
}

func captureOutcomes(t *testing.T) *outcomeRecorder {
	t.Helper()
	rec := &outcomeRecorder{}
	prev := logx.Reset()
	logx.SetWriter(safelog.NewWriter(logx.NewWriter(rec)))
	t.Cleanup(func() { logx.SetWriter(prev) })
	return rec
}

func cardKey(id int64) string {
	return fmt.Sprintf("local:cards:display:v1:1:public:ru:%d", id)
}

func cardCodec() display.Codec[card] {
	return display.Codec[card]{
		Format: 1,
		Validate: func(key string, v card) bool {
			return v.ID > 0 && key == cardKey(v.ID) && v.Revision > 0 && v.Title != "" && len(v.Title) <= 256
		},
	}
}

func fastPolicy(trusted bool) display.Policy {
	return display.Policy{
		Operation:    "card display",
		MaxAge:       250 * time.Millisecond,
		ClockError:   10 * time.Millisecond,
		TrustedClock: trusted,
		MaxBytes:     512,
		GetBudget:    80 * time.Millisecond,
		SourceBudget: 80 * time.Millisecond,
		UpdateBudget: 40 * time.Millisecond,
		MaxInFlight:  2,
		SourceRate:   rate.Limit(100),
		SourceBurst:  10,
	}
}

func TestConfigValidationAndZeroValue(t *testing.T) {
	srv := startRespServer(t, "127.0.0.1:0", nil)
	client := newTestClient(t, srv.addr, nil)

	twoSec := fastPolicy(true)
	twoSec.MaxAge, twoSec.ClockError = 2*time.Second, 25*time.Millisecond
	c2, err := display.New(client, twoSec, cardCodec())
	if err != nil || c2.Limit() != 1949*time.Millisecond {
		t.Fatalf("expected 1949ms horizon, got limit=%v err=%v", c2.Limit(), err)
	}

	noopLoad := func(context.Context) (card, bool, error) { return card{}, false, nil }
	var zero display.Cache[card]
	var nilCache *display.Cache[card]
	if zero.Limit() != 0 || nilCache.Limit() != 0 {
		t.Fatal("uninitialized cache reported positive horizon")
	}
	zero.Invalidate(t.Context(), cardKey(1))
	nilCache.Invalidate(t.Context(), cardKey(1))
	for _, tc := range []struct {
		name  string
		cache *display.Cache[card]
		key   string
		auth  func(context.Context) error
		load  func(context.Context) (card, bool, error)
	}{
		{"zero_cache", &zero, cardKey(1), display.Public, noopLoad},
		{"nil_cache", nilCache, cardKey(1), display.Public, noopLoad},
		{"empty_key", c2, "", display.Public, noopLoad},
		{"nil_authorize", c2, cardKey(1), nil, noopLoad},
		{"nil_load", c2, cardKey(1), display.Public, nil},
	} {
		if _, _, err := tc.cache.Get(t.Context(), tc.key, tc.auth, tc.load); !errors.Is(err, display.ErrConfig) {
			t.Fatalf("%s must fail closed, got %v", tc.name, err)
		}
	}

	base := fastPolicy(true)
	for name, mutate := range map[string]func(*display.Policy, *display.Codec[card], **goredis.Client){
		"empty_operation": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.Operation = "" },
		"long_operation": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) {
			p.Operation = strings.Repeat("a", 81)
		},
		"unsafe_operation": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.Operation = "bad:op\n" },
		"zero_max_age":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.MaxAge = 0 },
		"neg_clock_error":  func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.ClockError = -time.Millisecond },
		"zero_horizon": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) {
			p.MaxAge, p.ClockError = 51*time.Millisecond, 25*time.Millisecond
		},
		"clock_gt_half_max_age": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) {
			p.MaxAge, p.ClockError = 40*time.Millisecond, 25*time.Millisecond
		},
		"trusted_nil_cache":   func(p *display.Policy, _ *display.Codec[card], c **goredis.Client) { *c, p.TrustedClock = nil, true },
		"small_max_bytes":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.MaxBytes = 32 },
		"huge_max_bytes":      func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.MaxBytes = (1 << 20) + 1 },
		"zero_get_budget":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.GetBudget = 0 },
		"zero_src_budget":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.SourceBudget = 0 },
		"zero_upd_budget":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.UpdateBudget = 0 },
		"overflow_src_budget": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.SourceBudget = math.MaxInt64 },
		"overflow_get_src": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) {
			p.GetBudget, p.SourceBudget = math.MaxInt64/2+1, math.MaxInt64/2+1
		},
		"overflow_update_budget": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.UpdateBudget = math.MaxInt64 },
		"zero_in_flight":         func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.MaxInFlight = 0 },
		"zero_rate":              func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.SourceRate = 0 },
		"nan_rate": func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) {
			p.SourceRate = rate.Limit(math.NaN())
		},
		"inf_rate":     func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.SourceRate = rate.Inf },
		"zero_burst":   func(p *display.Policy, _ *display.Codec[card], _ **goredis.Client) { p.SourceBurst = 0 },
		"zero_format":  func(_ *display.Policy, codec *display.Codec[card], _ **goredis.Client) { codec.Format = 0 },
		"nil_validate": func(_ *display.Policy, codec *display.Codec[card], _ **goredis.Client) { codec.Validate = nil },
	} {
		t.Run(name, func(t *testing.T) {
			p, codec, c := base, cardCodec(), client
			mutate(&p, &codec, &c)
			if got, err := display.New(c, p, codec); got != nil || !errors.Is(err, display.ErrConfig) {
				t.Fatalf("expected ErrConfig for %s, got cache=%v err=%v", name, got != nil, err)
			}
		})
	}
}

func TestColdMissAndWarmHit(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	client := newTestClient(t, srv.addr, nil)
	p := fastPolicy(true)
	p.MaxAge = time.Second
	cache, err := display.New(client, p, cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	want := card{ID: 7, Title: "Studio A", Revision: 1}
	var loads atomic.Int32
	var loadStartMS int64
	got, found, err := cache.Get(t.Context(), cardKey(7), display.Public, func(context.Context) (card, bool, error) {
		loadStartMS = time.Now().UnixMilli()
		loads.Add(1)
		return want, true, nil
	})
	if err != nil || !found || got != want || loads.Load() != 1 {
		t.Fatalf("cold miss failed: got=%+v found=%t err=%v loads=%d", got, found, err, loads.Load())
	}
	stored, ok := srv.getEntry(cardKey(7))
	if !ok || stored.ttlMS <= 0 || stored.ttlMS > cache.Limit().Milliseconds() {
		t.Fatalf("expected bounded positive TTL, got ok=%t ttlMS=%d", ok, stored.ttlMS)
	}
	var env struct {
		Format          int    `json:"format"`
		Key             string `json:"key"`
		SampledBeforeMS int64  `json:"sampled_before_ms"`
		Value           card   `json:"value"`
	}
	if err := json.Unmarshal(stored.data, &env, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("invalid stored envelope: %v", err)
	}
	if env.Format != 1 || env.Key != cardKey(7) || env.Value != want || env.SampledBeforeMS <= 0 || env.SampledBeforeMS > loadStartMS {
		t.Fatalf("unexpected envelope: %+v loadStart=%d", env, loadStartMS)
	}

	rec.reset()
	got, found, err = cache.Get(t.Context(), cardKey(7), display.Public, func(context.Context) (card, bool, error) {
		loads.Add(1)
		return card{}, false, errors.New("should not call load on warm hit")
	})
	if err != nil || !found || got != want || loads.Load() != 1 || !rec.has("cache_hit") {
		t.Fatalf("warm hit failed: got=%+v found=%t err=%v loads=%d", got, found, err, loads.Load())
	}
}

func TestLateSetAfterDeleteBoundsStaleness(t *testing.T) {
	t.Run("within_bound_expires_by_sample_not_ttl", func(t *testing.T) {
		rec := captureOutcomes(t)
		synctest.Test(t, func(t *testing.T) {
			srv, client := newPipeTestClient(t)
			cache, err := display.New(client, fastPolicy(true), cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			key := cardKey(10)
			var mu sync.Mutex
			current := card{ID: 10, Title: "before", Revision: 1}
			type result struct {
				v     card
				found bool
				err   error
			}
			var wg sync.WaitGroup
			defer wg.Wait()
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			done := make(chan result, 1)
			wg.Go(func() {
				v, found, err := cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
					mu.Lock()
					snap := current
					mu.Unlock()
					close(entered)
					<-release
					return snap, true, nil
				})
				done <- result{v, found, err}
			})
			<-entered
			mu.Lock()
			current = card{ID: 10, Title: "after", Revision: 2}
			mu.Unlock()
			cache.Invalidate(t.Context(), key)
			if _, ok := srv.getEntry(key); ok {
				t.Fatal("expected empty cache after DEL")
			}
			unblock()
			if r := <-done; r.err != nil || !r.found || r.v.Revision != 1 {
				t.Fatalf("reader A failed: %+v", r)
			}
			entry, ok := srv.getEntry(key)
			if !ok {
				t.Fatal("expected late SET to populate within bound")
			}
			var env struct {
				SampledBeforeMS int64 `json:"sampled_before_ms"`
				Value           card  `json:"value"`
			}
			if err := json.Unmarshal(entry.data, &env); err != nil || env.Value.Revision != 1 {
				t.Fatalf("unexpected late SET payload: %v %+v", err, env)
			}
			srv.setRaw(key, entry.data, time.Minute)
			got, found, err := cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				return card{}, false, errors.New("expected cache hit before sample expiry")
			})
			if err != nil || !found || got.Revision != 1 {
				t.Fatalf("expected bounded stale hit before limit, got=%+v found=%t err=%v", got, found, err)
			}
			if wait := time.Until(time.UnixMilli(env.SampledBeforeMS + cache.Limit().Milliseconds() + 5)); wait > 0 {
				time.Sleep(wait)
			}
			rec.reset()
			got, found, err = cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				return current, true, nil
			})
			if err != nil || !found || got.Revision != 2 || got.Title != "after" || !rec.has("cache_stale") {
				t.Fatalf("expired sample was not replaced despite extended TTL: got=%+v found=%t err=%v", got, found, err)
			}
		})
	})

	t.Run("past_bound_skips_set_and_rejects_stale_source", func(t *testing.T) {
		rec := captureOutcomes(t)
		synctest.Test(t, func(t *testing.T) {
			srv, client := newPipeTestClient(t)
			policy := fastPolicy(true)
			policy.MaxAge = 400 * time.Millisecond
			policy.ClockError = 50 * time.Millisecond
			policy.GetBudget = 250 * time.Millisecond
			cache, err := display.New(client, policy, cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			if cache.Limit() != 299*time.Millisecond {
				t.Fatalf("Limit = %v, want 299ms", cache.Limit())
			}
			key := cardKey(11)
			srv.takeCmds()
			_, _, err = cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				time.Sleep(330 * time.Millisecond)
				return card{ID: 11, Title: "late", Revision: 1}, true, nil
			})
			if !errors.Is(err, display.ErrUnavailable) || !rec.has("cache_set_skipped") || !rec.has("source_stale") {
				t.Fatalf("expected ErrUnavailable + skipped SET on stale load between Limit and MaxAge, got err=%v", err)
			}
			if slices.Contains(srv.takeCmds(), "set") {
				t.Fatal("stale load sent SET past freshness limit")
			}
			if _, ok := srv.getEntry(key); ok {
				t.Fatal("stale load wrote to cache past freshness bound")
			}

			untrustedPolicy := policy
			untrustedPolicy.TrustedClock = false
			untrusted, err := display.New(nil, untrustedPolicy, cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			want := card{ID: 11, Title: "within-max-age", Revision: 2}
			got, found, err := untrusted.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				time.Sleep(330 * time.Millisecond)
				return want, true, nil
			})
			if err != nil || !found || got != want {
				t.Fatalf("untrusted clock between Limit and MaxAge = (%+v, %t, %v), want success", got, found, err)
			}
		})
	})

	t.Run("jitter_exhausted_ttl_skips_set_without_immortal_key", func(t *testing.T) {
		rec := captureOutcomes(t)
		synctest.Test(t, func(t *testing.T) {
			srv, client := newPipeTestClient(t)
			policy := fastPolicy(true)
			policy.MaxAge = 400 * time.Millisecond
			policy.ClockError = 50 * time.Millisecond
			policy.SourceBurst = 50
			policy.SourceRate = rate.Limit(1000)
			cache, err := display.New(client, policy, cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			sawSkipped := false
			for i := range 30 {
				key := cardKey(120 + int64(i))
				want := card{ID: 120 + int64(i), Title: "near-limit", Revision: 1}
				rec.reset()
				srv.takeCmds()
				got, found, err := cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
					time.Sleep(280 * time.Millisecond)
					return want, true, nil
				})
				cmds := srv.takeCmds()
				if errors.Is(err, display.ErrUnavailable) {
					if slices.Contains(cmds, "set") {
						t.Fatal("stale load issued SET")
					}
					continue
				}
				if err != nil || !found || got != want {
					t.Fatalf("attempt %d failed: got=%+v found=%t err=%v", i, got, found, err)
				}
				if rec.has("cache_set") {
					entry, ok := srv.getEntry(key)
					if !ok || entry.ttlMS <= 0 || entry.ttlMS > cache.Limit().Milliseconds() {
						t.Fatalf("SET wrote unbounded or immortal entry: ok=%t ttlMS=%d", ok, entry.ttlMS)
					}
					continue
				}
				if rec.has("cache_set_skipped") {
					if slices.Contains(cmds, "set") {
						t.Fatal("skipped SET still sent SET command")
					}
					if _, ok := srv.getEntry(key); ok {
						t.Fatal("skipped SET persisted entry in cache")
					}
					sawSkipped = true
					break
				}
				t.Fatalf("attempt %d emitted unexpected outcomes without cache_set or cache_set_skipped", i)
			}
			if !sawSkipped {
				t.Fatal("expected jitter near Limit to hit ms <= 0 cache_set_skipped path")
			}
		})
	})
}

func TestOutageTimeoutAuthTLSAndRecovery(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	client := newTestClient(t, srv.addr, nil)
	cache, err := display.New(client, fastPolicy(true), cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	key := cardKey(20)
	want := card{ID: 20, Title: "room", Revision: 1}
	var loads atomic.Int32
	loader := func(context.Context) (card, bool, error) { loads.Add(1); return want, true, nil }

	for _, tc := range []struct {
		name        string
		delay       time.Duration
		getErr      string
		wantOutcome string
	}{
		{"timeout", 120 * time.Millisecond, "", "cache_timeout"},
		{"noperm", 0, "NOPERM denied", "cache_auth"},
	} {
		srv.mu.Lock()
		srv.getDelay, srv.getErr = tc.delay, tc.getErr
		srv.mu.Unlock()
		srv.takeCmds()
		rec.reset()
		if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want ||
			!rec.has(tc.wantOutcome) || slices.Contains(srv.takeCmds(), "set") {
			t.Fatalf("%s fallback failed: got=%+v found=%t err=%v", tc.name, got, found, err)
		}
	}
	srv.mu.Lock()
	srv.getDelay, srv.getErr = 0, ""
	srv.mu.Unlock()

	authSrv := startRespServer(t, "127.0.0.1:0", nil)
	authSrv.mu.Lock()
	authSrv.authUser, authSrv.authPass = "svc_display", "secret"
	authSrv.mu.Unlock()
	authPolicy := fastPolicy(true)
	authPolicy.GetBudget = 250 * time.Millisecond
	for _, tc := range []struct{ name, user, pass string }{{"noauth", "", ""}, {"wrongpass", "svc_display", "wrong"}} {
		authCache, err := display.New(newTestClientWithAuth(t, authSrv.addr, tc.user, tc.pass, nil), authPolicy, cardCodec())
		if err != nil {
			t.Fatal(err)
		}
		authSrv.takeCmds()
		rec.reset()
		if got, found, err := authCache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want ||
			!rec.has("cache_auth") || slices.Contains(authSrv.takeCmds(), "set") {
			t.Fatalf("%s fallback failed: got=%+v found=%t err=%v", tc.name, got, found, err)
		}
	}

	hold1, hold2 := client.Conn(), client.Conn()
	defer hold1.Close()
	defer hold2.Close()
	if hold1.Ping(t.Context()).Err() != nil || hold2.Ping(t.Context()).Err() != nil {
		t.Fatal("could not borrow pool connections")
	}
	srv.takeCmds()
	rec.reset()
	if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want ||
		!rec.has("cache_timeout") || rec.has("cache_error") || slices.Contains(srv.takeCmds(), "set") {
		t.Fatalf("pool timeout was not classified as cache_timeout: got=%+v found=%t err=%v", got, found, err)
	}
	_ = hold1.Close()
	_ = hold2.Close()

	rec.reset()
	if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want || !rec.has("cache_set") {
		t.Fatalf("pre-outage warm fill failed: got=%+v found=%t err=%v", got, found, err)
	}
	srv.stop()
	rec.reset()
	if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want || !rec.has("cache_error") {
		t.Fatalf("outage fallback failed: got=%+v found=%t err=%v", got, found, err)
	}
	srv.restart(t)
	rec.reset()
	beforeRecovery := loads.Load()
	if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want ||
		loads.Load() != beforeRecovery+1 || !rec.has("cache_miss") || !rec.has("cache_set") {
		t.Fatalf("recovery fill failed: got=%+v found=%t err=%v loads=%d", got, found, err, loads.Load())
	}
	beforeHit := loads.Load()
	rec.reset()
	if got, found, err := cache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want ||
		loads.Load() != beforeHit || !rec.has("cache_hit") {
		t.Fatalf("recovery did not produce a cache hit: loads=%d err=%v", loads.Load(), err)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	tlsSrv := startRespServer(t, "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
	})
	tlsCache, err := display.New(newTestClient(t, tlsSrv.addr, &tls.Config{
		RootCAs: x509.NewCertPool(), ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12,
	}), fastPolicy(true), cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	rec.reset()
	if got, found, err := tlsCache.Get(t.Context(), key, display.Public, loader); err != nil || !found || got != want || !rec.has("cache_tls") {
		t.Fatalf("TLS failure did not classify as cache_tls: got=%+v found=%t err=%v", got, found, err)
	}
}

func TestCacheBypassWithoutClientAndUntrustedClock(t *testing.T) {
	rec := captureOutcomes(t)
	synctest.Test(t, func(t *testing.T) {
		noCache, err := display.New(nil, fastPolicy(false), cardCodec())
		if err != nil {
			t.Fatal(err)
		}
		want := card{ID: 30, Title: "direct", Revision: 1}
		got, found, err := noCache.Get(t.Context(), cardKey(30), display.Public, func(context.Context) (card, bool, error) {
			return want, true, nil
		})
		if err != nil || !found || got != want || !rec.has("cache_bypass") {
			t.Fatalf("cache-less bypass failed: got=%+v found=%t err=%v", got, found, err)
		}
		noCache.Invalidate(t.Context(), cardKey(30))

		rec.reset()
		_, _, err = noCache.Get(t.Context(), cardKey(30), display.Public, func(context.Context) (card, bool, error) {
			time.Sleep(260 * time.Millisecond)
			return want, true, nil
		})
		if !errors.Is(err, display.ErrUnavailable) || !rec.has("source_stale") {
			t.Fatalf("cache-less mode did not enforce monotonic MaxAge: %v", err)
		}
	})

	srv := startRespServer(t, "127.0.0.1:0", nil)
	srv.setRaw(cardKey(31), []byte("cached"), time.Minute)
	untrusted, err := display.New(newTestClient(t, srv.addr, nil), fastPolicy(false), cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	srv.takeCmds()
	got, found, err := untrusted.Get(t.Context(), cardKey(31), display.Public, func(context.Context) (card, bool, error) {
		return card{ID: 31, Title: "primary", Revision: 2}, true, nil
	})
	if err != nil || !found || got.Revision != 2 || len(srv.takeCmds()) != 0 {
		t.Fatalf("untrusted clock touched Valkey on read: got=%+v err=%v", got, err)
	}
	untrusted.Invalidate(t.Context(), cardKey(31))
	if _, ok := srv.getEntry(cardKey(31)); ok {
		t.Fatal("untrusted clock replica must still invalidate shared cache on write")
	}
}

func TestInvalidAndOversizedEntriesRepairCache(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	p := fastPolicy(true)
	p.MaxAge, p.ClockError, p.SourceBurst = 2*time.Second, 25*time.Millisecond, 20
	cache, err := display.New(newTestClient(t, srv.addr, nil), p, cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	key := cardKey(40)
	freshVal := card{ID: 40, Title: "clean", Revision: 3}
	nowMS := time.Now().UnixMilli()

	for _, tc := range []struct {
		name, raw, wantOutcome string
	}{
		{"empty", "", "cache_empty"},
		{"empty_object", "{}", "cache_invalid"},
		{"malformed", "{bad", "cache_invalid"},
		{"oversized_by_one", strings.Repeat("x", p.MaxBytes+1), "cache_invalid"},
		{"oversized_large", strings.Repeat("y", p.MaxBytes+2000), "cache_invalid"},
		{"wrong_format", fmt.Sprintf(`{"format":2,"key":%q,"sampled_before_ms":%d,"value":{"id":40,"title":"old","revision":1}}`, key, nowMS), "cache_invalid"},
		{"wrong_key", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":40,"title":"old","revision":1}}`, cardKey(41), nowMS), "cache_invalid"},
		{"unknown_envelope_field", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"extra":1,"value":{"id":40,"title":"old","revision":1}}`, key, nowMS), "cache_invalid"},
		{"unknown_value_field", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":40,"title":"old","revision":1,"extra":1}}`, key, nowMS), "cache_invalid"},
		{"invalid_value_id", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":99,"title":"old","revision":1}}`, key, nowMS), "cache_invalid"},
		{"zero_sample", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":0,"value":{"id":40,"title":"old","revision":1}}`, key), "cache_invalid"},
		{"future_sample", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":40,"title":"old","revision":1}}`, key, nowMS+60000), "cache_stale"},
		{"expired_sample", fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":40,"title":"old","revision":1}}`, key, nowMS-1949), "cache_stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			srv.setRaw(key, []byte(tc.raw), time.Minute)
			var loads atomic.Int32
			loader := func(context.Context) (card, bool, error) { loads.Add(1); return freshVal, true, nil }
			got, found, err := cache.Get(t.Context(), key, display.Public, loader)
			if err != nil || !found || got != freshVal || loads.Load() != 1 || !rec.has(tc.wantOutcome) || !rec.has("cache_set") {
				t.Fatalf("%s did not fallback and repair: got=%+v found=%t err=%v loads=%d", tc.name, got, found, err, loads.Load())
			}
			rec.reset()
			got, found, err = cache.Get(t.Context(), key, display.Public, loader)
			if err != nil || !found || got != freshVal || loads.Load() != 1 || !rec.has("cache_hit") {
				t.Fatalf("%s was not repaired into a warm hit: loads=%d err=%v", tc.name, loads.Load(), err)
			}
		})
	}
}

func TestAuthorizationOrderingAndErrors(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	p := fastPolicy(true)
	p.SourceBurst = 20
	cache, err := display.New(newTestClient(t, srv.addr, nil), p, cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	errDenied, errAuthDown, errDB := errors.New("denied"), errors.New("auth down"), errors.New("db failed")

	t.Run("denied_and_auth_error_before_lookup", func(t *testing.T) {
		key := cardKey(50)
		srv.takeCmds()
		var loads atomic.Int32
		if _, _, err := cache.Get(t.Context(), key, func(context.Context) error { return errDenied }, func(context.Context) (card, bool, error) {
			loads.Add(1)
			return card{}, false, nil
		}); !errors.Is(err, errDenied) || len(srv.takeCmds()) != 0 || loads.Load() != 0 {
			t.Fatal("denied caller must stop before lookup and load")
		}
		if _, _, err := cache.Get(t.Context(), key, func(context.Context) error { return errAuthDown }, func(context.Context) (card, bool, error) {
			return card{}, false, nil
		}); !errors.Is(err, errAuthDown) {
			t.Fatal("auth dependency error must not collapse into denial")
		}
	})

	t.Run("revoked_during_get", func(t *testing.T) {
		key := cardKey(50)
		if _, _, err := cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
			return card{ID: 50, Title: "public", Revision: 1}, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		rec.reset()
		var revoked atomic.Bool
		srv.withGetHook(t, "", func() { revoked.Store(true) })
		if _, _, err := cache.Get(t.Context(), key, func(context.Context) error {
			if revoked.Load() {
				return errDenied
			}
			return nil
		}, func(context.Context) (card, bool, error) {
			t.Fatal("revoked hit must not fall back to load")
			return card{}, false, nil
		}); !errors.Is(err, errDenied) {
			t.Fatalf("revocation during GET exposed cached hit: %v", err)
		}
		if rec.has("cache_hit") {
			t.Fatal("revoked cache lookup must not emit cache_hit")
		}
	})

	t.Run("stale_during_post_get_auth", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pipeSrv, pipeClient := newPipeTestClient(t)
			pipeCache, err := display.New(pipeClient, p, cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			key := cardKey(50)
			if _, _, err := pipeCache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				return card{ID: 50, Title: "public", Revision: 1}, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			rec.reset()
			pipeSrv.takeCmds()
			var afterGet atomic.Bool
			var slowLoads atomic.Int32
			pipeSrv.withGetHook(t, "", func() { afterGet.Store(true) })
			got, found, err := pipeCache.Get(t.Context(), key, func(context.Context) error {
				if afterGet.Swap(false) {
					time.Sleep(pipeCache.Limit() + 20*time.Millisecond)
				}
				return nil
			}, func(context.Context) (card, bool, error) {
				slowLoads.Add(1)
				return card{ID: 50, Title: "refreshed", Revision: 2}, true, nil
			})
			if err != nil || !found || got.Revision != 2 || afterGet.Load() || slowLoads.Load() != 1 ||
				rec.has("cache_hit") || !rec.has("cache_stale") || !rec.has("cache_set") || !slices.Equal(pipeSrv.takeCmds(), []string{"get", "set"}) {
				t.Fatalf("slow re-auth did not invalidate expired hit cleanly: got=%+v loads=%d err=%v hit=%t", got, slowLoads.Load(), err, rec.has("cache_hit"))
			}
			pipeSrv.withGetHook(t, "", nil)
			rec.reset()
			got, found, err = pipeCache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
				slowLoads.Add(1)
				return card{ID: 50, Title: "unexpected", Revision: 3}, true, nil
			})
			if err != nil || !found || got.Revision != 2 || slowLoads.Load() != 1 || !rec.has("cache_hit") {
				t.Fatalf("refreshed entry was not reused on next read: got=%+v loads=%d err=%v", got, slowLoads.Load(), err)
			}
		})
	})

	t.Run("revoked_during_load", func(t *testing.T) {
		missKey := cardKey(51)
		var allowLoad atomic.Bool
		allowLoad.Store(true)
		if _, _, err := cache.Get(t.Context(), missKey, func(context.Context) error {
			if !allowLoad.Load() {
				return errDenied
			}
			return nil
		}, func(context.Context) (card, bool, error) {
			allowLoad.Store(false)
			return card{ID: 51, Title: "secret", Revision: 1}, true, nil
		}); !errors.Is(err, errDenied) {
			t.Fatalf("revocation during load exposed data: %v", err)
		}
		if _, ok := srv.getEntry(missKey); ok {
			t.Fatal("revocation during load must not publish value to Valkey")
		}
	})

	t.Run("not_found_and_source_errors_not_cached", func(t *testing.T) {
		absentKey := cardKey(52)
		if got, found, err := cache.Get(t.Context(), absentKey, display.Public, func(context.Context) (card, bool, error) {
			return card{}, false, nil
		}); err != nil || found || got != (card{}) {
			t.Fatalf("expected clean not-found, got=%+v found=%t err=%v", got, found, err)
		}
		if _, ok := srv.getEntry(absentKey); ok {
			t.Fatal("absence must not be cached")
		}
		var allowLoad atomic.Bool
		allowLoad.Store(true)
		if _, found, err := cache.Get(t.Context(), absentKey, func(context.Context) error {
			if !allowLoad.Load() {
				return errDenied
			}
			return nil
		}, func(context.Context) (card, bool, error) {
			allowLoad.Store(false)
			return card{}, false, nil
		}); !errors.Is(err, errDenied) || found {
			t.Fatalf("revocation during not-found load leaked absence: found=%t err=%v", found, err)
		}
		if _, _, err := cache.Get(t.Context(), absentKey, display.Public, func(context.Context) (card, bool, error) {
			return card{}, false, errDB
		}); !errors.Is(err, errDB) {
			t.Fatalf("expected source error passthrough, got %v", err)
		}
		if _, ok := srv.getEntry(absentKey); ok {
			t.Fatal("source error must not be cached")
		}
	})

	for _, tc := range []struct {
		name        string
		id          int64
		setErr      string
		wantOutcome string
	}{
		{"revoked_during_set", 80, "", "cache_set"},
		{"revoked_during_failed_set", 82, "NOPERM denied", "cache_set_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			var allow atomic.Bool
			allow.Store(true)
			srv.withSetHook(t, tc.setErr, func() { allow.Store(false) })
			got, found, err := cache.Get(t.Context(), cardKey(tc.id), func(context.Context) error {
				if !allow.Load() {
					return errDenied
				}
				return nil
			}, func(context.Context) (card, bool, error) {
				return card{ID: tc.id, Title: tc.name, Revision: 1}, true, nil
			})
			if got != (card{}) || found || !errors.Is(err, errDenied) || !rec.has(tc.wantOutcome) {
				t.Fatalf("%s returned data: got=%+v found=%t err=%v", tc.name, got, found, err)
			}
		})
	}

	t.Run("canceled_during_set", func(t *testing.T) {
		callCtx, stop := context.WithCancel(t.Context())
		defer stop()
		var afterSet, authAfterSet atomic.Bool
		srv.withSetHook(t, "", func() { afterSet.Store(true); stop() })
		got, found, err := cache.Get(callCtx, cardKey(83), func(context.Context) error {
			if afterSet.Load() {
				authAfterSet.Store(true)
			}
			return nil
		}, func(context.Context) (card, bool, error) {
			return card{ID: 83, Title: "canceled", Revision: 1}, true, nil
		})
		if got != (card{}) || found || !errors.Is(err, context.Canceled) || authAfterSet.Load() {
			t.Fatalf("cancel during SET did not stop before post-SET auth: got=%+v found=%t err=%v authAfterSet=%t", got, found, err, authAfterSet.Load())
		}
	})

	t.Run("canceled_during_post_set_auth", func(t *testing.T) {
		callCtx, stop := context.WithCancel(t.Context())
		defer stop()
		var afterSet atomic.Bool
		srv.withSetHook(t, "", func() { afterSet.Store(true) })
		got, found, err := cache.Get(callCtx, cardKey(84), func(context.Context) error {
			if afterSet.Swap(false) {
				stop()
			}
			return nil
		}, func(context.Context) (card, bool, error) {
			return card{ID: 84, Title: "cancel-auth", Revision: 1}, true, nil
		})
		if got != (card{}) || found || !errors.Is(err, context.Canceled) || afterSet.Load() {
			t.Fatalf("cancel during post-SET auth exposed data: got=%+v found=%t err=%v", got, found, err)
		}
	})

	t.Run("stale_during_post_set_auth", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pipeSrv, pipeClient := newPipeTestClient(t)
			pipeCache, err := display.New(pipeClient, p, cardCodec())
			if err != nil {
				t.Fatal(err)
			}
			rec.reset()
			var afterSet atomic.Bool
			pipeSrv.withSetHook(t, "", func() { afterSet.Store(true) })
			got, found, err := pipeCache.Get(t.Context(), cardKey(86), func(context.Context) error {
				if afterSet.Swap(false) {
					time.Sleep(pipeCache.Limit() + 20*time.Millisecond)
				}
				return nil
			}, func(context.Context) (card, bool, error) {
				return card{ID: 86, Title: "stale-auth", Revision: 1}, true, nil
			})
			if got != (card{}) || found || !errors.Is(err, display.ErrUnavailable) || !rec.has("source_stale") || afterSet.Load() {
				t.Fatalf("slow post-SET auth did not reject stale source: got=%+v found=%t err=%v", got, found, err)
			}
		})
	})
}

func TestAdmissionBudgetsAndNonBlockingInvalidate(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	client := newTestClient(t, srv.addr, nil)
	p := fastPolicy(true)
	p.MaxInFlight, p.SourceRate, p.SourceBurst = 2, rate.Limit(0.01), 2
	cache, err := display.New(client, p, cardCodec())
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	entered, release := make(chan struct{}, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	for i := range 2 {
		id := int64(60 + i)
		wg.Go(func() {
			_, _, _ = cache.Get(t.Context(), cardKey(id), display.Public, func(context.Context) (card, bool, error) {
				entered <- struct{}{}
				<-release
				return card{ID: id, Title: "held", Revision: 1}, true, nil
			})
		})
	}
	<-entered
	<-entered

	srv.takeCmds()
	rec.reset()
	if _, _, err := cache.Get(t.Context(), cardKey(62), display.Public, func(context.Context) (card, bool, error) {
		t.Fatal("saturated slots called load")
		return card{}, false, nil
	}); !errors.Is(err, display.ErrUnavailable) || !rec.has("display_capacity") {
		t.Fatalf("expected display_capacity rejection, got %v", err)
	}
	cache.Invalidate(t.Context(), cardKey(60))
	if !rec.has("cache_del_skipped") || len(srv.takeCmds()) != 0 {
		t.Fatal("saturated slots did not skip Invalidate without touching Valkey")
	}
	unblock()
	wg.Wait()

	rec.reset()
	var loads atomic.Int32
	if _, _, err := cache.Get(t.Context(), cardKey(63), display.Public, func(context.Context) (card, bool, error) {
		loads.Add(1)
		return card{ID: 63, Title: "rate", Revision: 1}, true, nil
	}); !errors.Is(err, display.ErrUnavailable) || loads.Load() != 0 || !rec.has("source_rejected") {
		t.Fatalf("expected source_rejected before load, err=%v loads=%d", err, loads.Load())
	}

	p2 := fastPolicy(true)
	cache2, err := display.New(client, p2, cardCodec())
	if err != nil {
		t.Fatal(err)
	}
	tight, cancelTight := context.WithTimeout(t.Context(), p2.SourceBudget+local.CallerReserve+15*time.Millisecond)
	defer cancelTight()
	srv.takeCmds()
	rec.reset()
	if got, found, err := cache2.Get(tight, cardKey(64), display.Public, func(context.Context) (card, bool, error) {
		return card{ID: 64, Title: "tight", Revision: 1}, true, nil
	}); err != nil || !found || got.ID != 64 || !rec.has("cache_bypass") || len(srv.takeCmds()) != 0 {
		t.Fatalf("insufficient GET+source budget did not bypass cache: got=%+v err=%v", got, err)
	}

	tooShort, cancelShort := context.WithTimeout(t.Context(), p2.SourceBudget)
	defer cancelShort()
	if _, _, err := cache2.Get(tooShort, cardKey(65), display.Public, func(context.Context) (card, bool, error) {
		t.Fatal("exhausted source budget called load")
		return card{}, false, nil
	}); !errors.Is(err, display.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable on insufficient source budget, got %v", err)
	}

	delShort, cancelDel := context.WithTimeout(t.Context(), p2.UpdateBudget)
	defer cancelDel()
	srv.takeCmds()
	cache2.Invalidate(delShort, cardKey(60))
	if len(srv.takeCmds()) != 0 {
		t.Fatal("insufficient update budget sent DEL")
	}

	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, _, err := cache2.Get(canceled, cardKey(66), func(context.Context) error {
		t.Fatal("canceled context called authorize")
		return nil
	}, func(context.Context) (card, bool, error) {
		t.Fatal("canceled context called load")
		return card{}, false, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestStoreWriteFailuresAndSkips(t *testing.T) {
	rec := captureOutcomes(t)
	srv := startRespServer(t, "127.0.0.1:0", nil)
	p := fastPolicy(true)
	p.MaxAge, p.MaxBytes = time.Second, 180
	cache, err := display.New(newTestClient(t, srv.addr, nil), p, cardCodec())
	if err != nil {
		t.Fatal(err)
	}

	srv.mu.Lock()
	srv.setErr, srv.delErr = "NOPERM set denied", "NOPERM del denied"
	srv.mu.Unlock()
	key := cardKey(70)
	want := card{ID: 70, Title: "ok", Revision: 1}
	if got, found, err := cache.Get(t.Context(), key, display.Public, func(context.Context) (card, bool, error) {
		return want, true, nil
	}); err != nil || !found || got != want || !rec.has("cache_set_failed") {
		t.Fatalf("SET failure broke primary read: got=%+v found=%t err=%v", got, found, err)
	}
	rec.reset()
	cache.Invalidate(t.Context(), key)
	if !rec.has("cache_del_failed") {
		t.Fatal("expected cache_del_failed outcome")
	}

	srv.mu.Lock()
	srv.setErr, srv.delErr = "", ""
	srv.mu.Unlock()
	for _, tc := range []struct {
		name string
		key  string
		val  card
	}{
		{"oversized", cardKey(71), card{ID: 71, Title: strings.Repeat("a", 120), Revision: 1}},
		{"invalid", cardKey(72), card{ID: 73, Title: "wrong-id", Revision: 1}},
	} {
		rec.reset()
		if got, found, err := cache.Get(t.Context(), tc.key, display.Public, func(context.Context) (card, bool, error) {
			return tc.val, true, nil
		}); err != nil || !found || got != tc.val || !rec.has("cache_set_skipped") {
			t.Fatalf("%s did not skip SET cleanly: got=%+v found=%t err=%v", tc.name, got, found, err)
		}
		if _, ok := srv.getEntry(tc.key); ok {
			t.Fatalf("%s payload was written to Valkey", tc.name)
		}
	}
}

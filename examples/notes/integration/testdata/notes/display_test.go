//go:build integration

package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
)

type previewTrace struct {
	mu          sync.Mutex
	reader      *pgxpool.Pool
	events      []string
	afterSelect func()
}

func (p *previewTrace) setReader(reader *pgxpool.Pool) {
	p.mu.Lock()
	p.reader = reader
	p.mu.Unlock()
}

func (p *previewTrace) readerPool() *pgxpool.Pool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reader
}

func (p *previewTrace) reset() {
	p.mu.Lock()
	p.events = nil
	p.afterSelect = nil
	p.mu.Unlock()
}

func (p *previewTrace) setAfterSelect(fn func()) {
	p.mu.Lock()
	p.afterSelect = fn
	p.mu.Unlock()
}

func (p *previewTrace) appendEvent(ev string) {
	p.mu.Lock()
	p.events = append(p.events, ev)
	p.mu.Unlock()
}

func (p *previewTrace) takeEvents() []string {
	p.mu.Lock()
	out := p.events
	p.events = nil
	p.mu.Unlock()
	return out
}

func (p *previewTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	p.appendEvent("source")
	return ctx
}

func (p *previewTrace) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	p.mu.Lock()
	run := p.afterSelect
	if data.Err == nil && data.CommandTag.Select() && run != nil {
		p.afterSelect = nil
	} else {
		run = nil
	}
	p.mu.Unlock()
	if run != nil {
		run()
	}
}

func (*previewTrace) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (*previewTrace) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (p *previewTrace) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		name := cmd.Name()
		if reader := p.readerPool(); name == "set" && reader != nil && reader.Stat().AcquiredConns() != 0 {
			p.appendEvent("lease")
		}
		p.appendEvent(name)
		return next(ctx, cmd)
	}
}

func (p *previewTrace) show(t *testing.T, ctx context.Context, v *Preview, id int64, want Note, wantErr error, events string) {
	t.Helper()
	got, err := v.Show(ctx, id, func() bool { return true })
	observed := p.takeEvents()
	if got != want || !errors.Is(err, wantErr) || strings.Join(observed, " ") != events {
		t.Fatalf("unexpected display outcome %T, matching note=%t, observed steps=%v", err, got == want, observed)
	}
}

type selectGateKey struct{}

type selectGate struct {
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (g *selectGate) arm() (chan struct{}, chan struct{}) {
	entered := make(chan struct{})
	release := make(chan struct{})
	g.mu.Lock()
	g.armed = true
	g.entered = entered
	g.release = release
	g.mu.Unlock()
	return entered, release
}

func (*selectGate) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(data.SQL, "SELECT "+projection+" FROM app.note") {
		return context.WithValue(ctx, selectGateKey{}, true)
	}
	return ctx
}

func (g *selectGate) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil || ctx.Value(selectGateKey{}) == nil {
		return
	}
	g.mu.Lock()
	if !g.armed {
		g.mu.Unlock()
		return
	}
	g.armed = false
	entered, release := g.entered, g.release
	g.mu.Unlock()
	close(entered)
	<-release
}

type previewEnv struct {
	writer   *pgxpool.Pool
	reader   *pgxpool.Pool
	observer *pgx.Conn
	notes    Notes
	cache    *goredis.Client
	witness  *goredis.Client
	admin    *goredis.Client
	trace    *previewTrace
	before   Note
	after    Note
}

func newDisplayCache(t *testing.T) *goredis.Client {
	t.Helper()
	c, err := redis.NewClient(redis.Config{
		Address: "127.0.0.1:6380", User: "notes_display", MaxConns: 1,
		PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("cache configuration failed")
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func setupPreviewEnv(t *testing.T, ctx context.Context) *previewEnv {
	t.Helper()
	writer, err := postgres.NewPool(ctx, "notes", postgres.Config{
		Address: "127.0.0.1:5432", Database: "notes", User: "notes_app", MaxConns: 1,
		PasswordFile: "/run/probe/notes_app", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("application pool failed")
	}
	t.Cleanup(writer.Close)
	cfg := writer.Config()
	operator := cfg.ConnConfig.Copy()
	password, err := os.ReadFile("/run/probe/postgres")
	if err != nil {
		t.Fatal("operator credentials unavailable")
	}
	operator.User, operator.Password = "postgres", string(password)
	observer, err := pgx.ConnectConfig(ctx, operator)
	if err != nil {
		t.Fatal("observer connection failed")
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = observer.Close(cleanCtx)
	})
	if _, err := observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(140,145) id`); err != nil {
		t.Fatal("could not seed display cases")
	}
	trace := &previewTrace{}
	readerCfg := writer.Config()
	readerCfg.MaxConns = 4
	readerCfg.ConnConfig.Tracer = trace
	reader, err := pgxpool.NewWithConfig(ctx, readerCfg)
	if err != nil {
		t.Fatal("reader pool failed")
	}
	t.Cleanup(reader.Close)
	if writer.Ping(ctx) != nil || reader.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	notes := Notes{DB: reader, SpaceID: 1}
	cache, witness := newDisplayCache(t), newDisplayCache(t)
	adminOpts := *witness.Options()
	adminPassword, err := os.ReadFile("/run/probe/valkey_admin")
	if err != nil {
		t.Fatal("cache operator credentials unavailable")
	}
	adminOpts.Username = "operator"
	adminOpts.Password = string(adminPassword)
	admin := goredis.NewClient(&adminOpts)
	t.Cleanup(func() { _ = admin.Close() })
	if cache.Del(ctx, displayKey(1, 140), displayKey(1, 141)).Err() != nil {
		t.Fatal("cache setup failed")
	}
	trace.setReader(reader)
	cache.AddHook(trace)
	return &previewEnv{
		writer:   writer,
		reader:   reader,
		observer: observer,
		notes:    notes,
		cache:    cache,
		witness:  witness,
		admin:    admin,
		trace:    trace,
		before:   Note{Title: "before", Revision: 1},
		after:    Note{Title: "after", Revision: 2},
	}
}

func TestPreview(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	env := setupPreviewEnv(t, ctx)

	t.Run("late_set", func(t *testing.T) { env.lateSet(t, ctx) })
	t.Run("contention", func(t *testing.T) { env.contention(t, ctx) })
	t.Run("pools", func(t *testing.T) { env.pools(t, ctx) })
}

func (e *previewEnv) lateSet(t *testing.T, ctx context.Context) {
	key := displayKey(1, 140)
	if e.witness.Set(ctx, key, "", time.Minute).Err() != nil {
		t.Fatal("could not seed an empty display")
	}
	edit := Edit{ID: 140, Actor: 7, Expected: 1, Op: [16]byte{140}, Title: "after"}
	editor := Notes{DB: e.writer, SpaceID: 1}
	view := NewPreview(e.notes, e.cache)
	e.trace.reset()
	e.trace.setAfterSelect(func() {
		result, err := editor.Rename(ctx, edit)
		if err != nil || result != (EditResult{Revision: 2, Changed: true}) {
			t.Error("concurrent edit failed")
			return
		}
		var committed bool
		if err := e.observer.QueryRow(ctx, "SELECT revision=2 AND title='after' FROM app.note WHERE space_id=1 AND id=140").Scan(&committed); err != nil || !committed {
			t.Error("expected a committed change before invalidation")
			return
		}
		view.Invalidate(ctx, edit.ID, result)
		if !errors.Is(e.witness.Get(ctx, key).Err(), goredis.Nil) {
			t.Error("invalidation did not remove the old value")
		}
	})
	e.trace.show(t, ctx, view, 140, e.before, nil, "get source del set")
	raw, err := e.witness.Get(ctx, key).Bytes()
	var cached displayNote
	if err != nil || json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) != nil ||
		cached.ID != 140 || cached.Revision != 1 || cached.Title != "before" {
		t.Fatal("late fill lost the original cached value")
	}
	pttl, err := e.admin.PTTL(ctx, key).Result()
	if err != nil || pttl <= 0 || pttl > displayTTL {
		t.Fatal("late fill exceeded bounded TTL")
	}
	replay, err := editor.Rename(ctx, edit)
	if err != nil || replay != (EditResult{Revision: 2}) {
		t.Fatal("expected the original receipt")
	}
	view.Invalidate(ctx, edit.ID, replay)
	e.trace.show(t, ctx, view, 140, e.before, nil, "get")
	staleWrite := Edit{ID: 140, Actor: 7, Expected: 1, Op: [16]byte{141}, Title: "from-stale"}
	if got, err := editor.Rename(ctx, staleWrite); !errors.Is(err, ErrVersionConflict) || got != (EditResult{}) {
		t.Fatal("stale cached revision authorized a protected rename")
	}
	var intact bool
	if err := e.observer.QueryRow(ctx, `SELECT revision=2 AND title='after'
		AND NOT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND actor=7 AND op=$1)
		FROM app.note WHERE space_id=1 AND id=140`, staleWrite.Op).Scan(&intact); err != nil || !intact {
		t.Fatal("rejected stale rename altered committed state")
	}
	if got, err := e.notes.Get(ctx, 140); err != nil || got != e.after {
		t.Fatal("authoritative read followed the late fill")
	}
	e.trace.takeEvents()
	time.Sleep(pttl + 50*time.Millisecond)
	e.trace.show(t, ctx, view, 140, e.after, nil, "get source set")
}

type dialSignalHook struct {
	mu      sync.Mutex
	onError func()
}

func (h *dialSignalHook) set(fn func()) {
	h.mu.Lock()
	h.onError = fn
	h.mu.Unlock()
}

func (h *dialSignalHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := next(ctx, network, addr)
		if err != nil {
			h.mu.Lock()
			fn := h.onError
			h.onError = nil
			h.mu.Unlock()
			if fn != nil {
				fn()
			}
		}
		return conn, err
	}
}

func (*dialSignalHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook { return next }

func (*dialSignalHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (e *previewEnv) contention(t *testing.T, ctx context.Context) {
	var gate selectGate
	sharedCfg := e.writer.Config()
	sharedCfg.MaxConns = 2
	sharedCfg.ConnConfig.Tracer = &gate
	shared, err := pgxpool.NewWithConfig(ctx, sharedCfg)
	if err != nil {
		t.Fatal("shared pool failed")
	}
	t.Cleanup(shared.Close)
	sharedNotes := Notes{DB: shared, SpaceID: 1}
	if sharedNotes.Check(ctx) != nil {
		t.Fatal("shared pool readiness check failed")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("could not reserve closed cache port")
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()
	deadCache, err := redis.NewClient(redis.Config{
		Address: deadAddr, User: "notes_display", MaxConns: 1,
		PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("unavailable cache client setup failed")
	}
	t.Cleanup(func() { _ = deadCache.Close() })

	deadHook := &dialSignalHook{}
	deadCache.AddHook(deadHook)

	cases := []struct {
		name     string
		id       int64
		title    string
		op       byte
		view     *Preview
		waitDial bool
	}{
		{"valkey_unavailable", 144, "contended-outage", 144, NewPreview(sharedNotes, deadCache), true},
		{"no_cache", 145, "contended-nocache", 145, NewPreview(sharedNotes, nil), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entered, release := gate.arm()
			releaseOnce := sync.OnceFunc(func() { close(release) })
			type showResult struct {
				note Note
				err  error
			}
			done1 := make(chan showResult, 1)
			done2 := make(chan showResult, 1)
			secondStarted := make(chan struct{})
			startSecond := sync.OnceFunc(func() { close(secondStarted) })
			var wg sync.WaitGroup
			defer func() {
				releaseOnce()
				wg.Wait()
			}()
			heldAt := time.Now()
			wg.Go(func() {
				got, err := tc.view.Show(ctx, tc.id, func() bool { return true })
				done1 <- showResult{note: got, err: err}
			})
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("display read did not reach primary SELECT")
			}
			if shared.Stat().AcquiredConns() != 1 {
				t.Fatalf("expected 1 acquired pool connection during held display read, got %d", shared.Stat().AcquiredConns())
			}
			acquires := shared.Stat().AcquireCount()
			var secondDialed chan struct{}
			if tc.waitDial {
				secondDialed = make(chan struct{})
				deadHook.set(sync.OnceFunc(func() { close(secondDialed) }))
			}
			wg.Go(func() {
				got, err := tc.view.Show(ctx, tc.id, func() bool {
					startSecond()
					return true
				})
				done2 <- showResult{note: got, err: err}
			})
			<-secondStarted
			if secondDialed != nil {
				select {
				case <-secondDialed:
				case <-ctx.Done():
					t.Fatal("second display read did not complete failed cache dial")
				}
			}
			edit := Edit{ID: tc.id, Actor: 7, Expected: 1, Op: [16]byte{tc.op}, Title: tc.title}
			res, err := sharedNotes.Rename(ctx, edit)
			if err != nil || res != (EditResult{Revision: 2, Changed: true}) {
				t.Fatalf("write failed on reserved pool connection: res=%+v err=%v", res, err)
			}
			if err := sharedNotes.Check(ctx); err != nil {
				t.Fatalf("readiness check failed on reserved pool connection: %v", err)
			}
			if shared.Stat().AcquiredConns() != 1 {
				t.Fatalf("expected coalesced display reads to hold only 1 connection during write and readiness, got %d", shared.Stat().AcquiredConns())
			}
			holdElapsed := time.Since(heldAt)
			releaseOnce()
			first := <-done1
			second := <-done2
			if first.err != nil {
				if !errors.Is(first.err, context.DeadlineExceeded) || holdElapsed < 400*time.Millisecond {
					t.Fatalf("held display read failed unexpectedly after %v: %v", holdElapsed, first.err)
				}
			} else if first.note != e.before {
				t.Fatalf("held display read returned unexpected note: %+v", first.note)
			}
			committed := Note{Title: tc.title, Revision: 2}
			if second.err != nil {
				if !errors.Is(second.err, context.DeadlineExceeded) || holdElapsed < 400*time.Millisecond {
					t.Fatalf("second display read failed unexpectedly after %v: %v", holdElapsed, second.err)
				}
			} else {
				switch second.note {
				case e.before:
					if shared.Stat().AcquireCount() != acquires+2 {
						t.Fatalf("coalesced display read acquired an extra pool connection: got %d, want %d", shared.Stat().AcquireCount(), acquires+2)
					}
				case committed:
				default:
					t.Fatalf("second display read returned unexpected note: %+v", second.note)
				}
			}
			if shared.Stat().AcquiredConns() != 0 {
				t.Fatalf("expected 0 acquired connections after release, got %d", shared.Stat().AcquiredConns())
			}
			got, err := tc.view.Show(ctx, tc.id, func() bool { return true })
			if err != nil || got != committed {
				t.Fatalf("post-release display read did not observe committed revision: got=%+v err=%v", got, err)
			}
		})
	}
}

func (e *previewEnv) pools(t *testing.T, ctx context.Context) {
	singleCfg := e.writer.Config()
	singleCfg.MaxConns = 1
	singleCfg.ConnConfig.Tracer = e.trace
	single, err := pgxpool.NewWithConfig(ctx, singleCfg)
	if err != nil {
		t.Fatal("single pool failed")
	}
	t.Cleanup(single.Close)
	if single.Ping(ctx) != nil {
		t.Fatal("single pool login failed")
	}
	cached := Note{Title: "cached", Revision: 9}
	key := displayKey(1, 141)
	data, err := json.Marshal(displayNote{ID: 141, Title: cached.Title, Revision: cached.Revision})
	if err != nil || e.witness.Set(ctx, key, data, time.Minute).Err() != nil {
		t.Fatal("cache seed failed")
	}
	e.trace.reset()
	view := NewPreview(Notes{DB: single, SpaceID: 1}, e.cache)
	busy, err := single.Acquire(ctx)
	if err != nil {
		t.Fatal("could not borrow the database connection")
	}
	releaseBusy := sync.OnceFunc(busy.Release)
	defer releaseBusy()
	e.trace.show(t, ctx, view, 141, cached, nil, "get")
	hold := e.cache.Conn()
	defer hold.Close()
	if hold.Get(ctx, key).Err() != nil {
		t.Fatal("could not borrow the cache connection")
	}
	e.trace.takeEvents()
	timeouts := e.cache.PoolStats().Timeouts
	canceled := single.Stat().CanceledAcquireCount()
	e.trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "get")
	releaseBusy()
	e.trace.show(t, ctx, view, 141, e.before, nil, "get source")
	if single.Stat().CanceledAcquireCount() != canceled+1 || e.cache.PoolStats().Timeouts != timeouts+2 {
		t.Fatal("expected one database wait and two cache waits")
	}
}

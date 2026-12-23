//go:build integration

package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
)

type previewEnvelope struct {
	Format          int         `json:"format"`
	Key             string      `json:"key"`
	SampledBeforeMS int64       `json:"sampled_before_ms"`
	Value           displayNote `json:"value"`
}

type previewTrace struct {
	mu          sync.Mutex
	reader      *pgxpool.Pool
	events      []string
	startedMS   int64
	afterSelect func()
	afterGet    func(context.Context)
	afterSet    func()
}

func (p *previewTrace) reset() {
	p.mu.Lock()
	p.events = nil
	p.startedMS = 0
	p.afterSelect = nil
	p.afterGet = nil
	p.afterSet = nil
	p.mu.Unlock()
}

func (p *previewTrace) setAfterSelect(fn func()) {
	p.mu.Lock()
	p.afterSelect = fn
	p.mu.Unlock()
}

func (p *previewTrace) setAfterGet(fn func(context.Context)) {
	p.mu.Lock()
	p.afterGet = fn
	p.mu.Unlock()
}

func (p *previewTrace) setAfterSet(fn func()) {
	p.mu.Lock()
	p.afterSet = fn
	p.mu.Unlock()
}

func (p *previewTrace) lastStartedMS() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.startedMS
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
	p.mu.Lock()
	p.startedMS = time.Now().UnixMilli()
	p.events = append(p.events, "source")
	p.mu.Unlock()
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
		if name == "set" && p.reader.Stat().AcquiredConns() != 0 {
			p.appendEvent("lease")
		}
		p.appendEvent(name)
		err := next(ctx, cmd)
		p.mu.Lock()
		afterGet, afterSet := p.afterGet, p.afterSet
		p.mu.Unlock()
		if name == "get" && err == nil && afterGet != nil {
			afterGet(ctx)
		}
		if name == "set" && err == nil && afterSet != nil {
			afterSet()
		}
		return err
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

func mustPreview(t *testing.T, n Notes, c *goredis.Client, trustedClock bool) *Preview {
	t.Helper()
	v, err := NewPreview(n, c, trustedClock)
	if err != nil {
		t.Fatalf("preview setup failed: %v", err)
	}
	return v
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

func (g *selectGate) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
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

func TestPreview(t *testing.T) {
	const horizon = 1949
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer, err := postgres.NewPool(ctx, "notes", postgres.Config{
		Address: "127.0.0.1:5432", Database: "notes", User: "notes_app", MaxConns: 1,
		PasswordFile: "/run/probe/notes_app", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("application pool failed")
	}
	defer writer.Close()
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
	defer observer.Close(ctx)
	if _, err := observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(140,145) id`); err != nil {
		t.Fatal("could not seed display cases")
	}
	var trace previewTrace
	readerCfg := writer.Config()
	readerCfg.MaxConns = 4
	readerCfg.ConnConfig.Tracer = &trace
	reader, err := pgxpool.NewWithConfig(ctx, readerCfg)
	if err != nil {
		t.Fatal("reader pool failed")
	}
	defer reader.Close()
	if writer.Ping(ctx) != nil || reader.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	notes := Notes{DB: reader, SpaceID: 1}
	newCache := func(t *testing.T) *goredis.Client {
		t.Helper()
		c, err := redis.NewClient("notes", redis.Config{
			Address: "127.0.0.1:6380", User: "notes_display", MaxConns: 1,
			PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
		})
		if err != nil {
			t.Fatal("cache configuration failed")
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	cache, witness := newCache(t), newCache(t)
	adminOpts := *witness.Options()
	adminPassword, err := os.ReadFile("/run/probe/valkey_admin")
	if err != nil {
		t.Fatal("cache operator credentials unavailable")
	}
	adminOpts.Username = "operator"
	adminOpts.Password = string(adminPassword)
	admin := goredis.NewClient(&adminOpts)
	defer admin.Close()
	if cache.Del(ctx, displayKey(1, 142), displayKey(1, 143)).Err() != nil {
		t.Fatal("cache setup failed")
	}
	trace.mu.Lock()
	trace.reader = reader
	trace.mu.Unlock()
	cache.AddHook(&trace)
	before := Note{Title: "before", Revision: 1}
	after := Note{Title: "after", Revision: 2}
	if mustPreview(t, notes, cache, true).Limit() != horizon*time.Millisecond {
		t.Fatal("expected a 1949 millisecond freshness horizon")
	}

	t.Run("late_set", func(t *testing.T) {
		key := displayKey(1, 140)
		if witness.Set(ctx, key, "", time.Minute).Err() != nil {
			t.Fatal("could not seed an empty display")
		}
		edit := Edit{ID: 140, Actor: 7, Expected: 1, Op: [16]byte{140}, Title: "after"}
		editor := Notes{DB: writer, SpaceID: 1}
		view := mustPreview(t, notes, cache, true)
		trace.reset()
		trace.setAfterSelect(func() {
			result, err := editor.Rename(ctx, edit)
			if err != nil || result != (EditResult{Revision: 2, Changed: true}) {
				t.Fatal("concurrent edit failed")
			}
			var committed bool
			if err := observer.QueryRow(ctx, "SELECT revision=2 AND title='after' FROM app.note WHERE space_id=1 AND id=140").Scan(&committed); err != nil || !committed {
				t.Fatal("expected a committed change before invalidation")
			}
			view.Invalidate(ctx, edit.ID, result)
			if !errors.Is(witness.Get(ctx, key).Err(), goredis.Nil) {
				t.Fatal("invalidation did not remove the old value")
			}
		})
		start := time.Now().UnixMilli()
		trace.show(t, ctx, view, 140, before, nil, "get source del set")
		raw, err := witness.Get(ctx, key).Bytes()
		var env previewEnvelope
		if err != nil || json.Unmarshal(raw, &env) != nil || env.Value.Revision != 1 || env.Value.Title != "before" ||
			env.Key != key || env.Format != 1 ||
			env.SampledBeforeMS < start || env.SampledBeforeMS > trace.lastStartedMS() {
			t.Fatal("late fill lost the original value or source timestamp")
		}
		if pttl, err := admin.PTTL(ctx, key).Result(); err != nil || pttl <= 0 || pttl > horizon*time.Millisecond {
			t.Fatal("late fill exceeded bounded TTL")
		}
		replay, err := editor.Rename(ctx, edit)
		if err != nil || replay != (EditResult{Revision: 2}) {
			t.Fatal("expected the original receipt")
		}
		view.Invalidate(ctx, edit.ID, replay)
		trace.show(t, ctx, view, 140, before, nil, "get")
		staleWrite := Edit{ID: 140, Actor: 7, Expected: 1, Op: [16]byte{141}, Title: "from-stale"}
		if got, err := editor.Rename(ctx, staleWrite); !errors.Is(err, ErrConflict) || got != (EditResult{}) {
			t.Fatal("stale cached revision authorized a protected rename")
		}
		var intact bool
		if err := observer.QueryRow(ctx, `SELECT revision=2 AND title='after'
			AND NOT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND actor=7 AND op=$1)
			FROM app.note WHERE space_id=1 AND id=140`, pgtype.UUID{Bytes: staleWrite.Op, Valid: true}).Scan(&intact); err != nil || !intact {
			t.Fatal("rejected stale rename altered committed state")
		}
		if got, err := notes.Get(ctx, 140); err != nil || got != after {
			t.Fatal("authoritative read followed the late fill")
		}
		trace.takeEvents()
		if !admin.Expire(ctx, key, time.Minute).Val() {
			t.Fatal("could not retain late fill for age expiry proof")
		}
		if wait := time.Until(time.UnixMilli(env.SampledBeforeMS + horizon + 5)); wait > 0 {
			time.Sleep(wait)
		}
		trace.show(t, ctx, view, 140, after, nil, "get source set")
	})

	t.Run("oversized_repair", func(t *testing.T) {
		key := displayKey(1, 141)
		peer := newCache(t)
		if err := peer.Set(ctx, key, strings.Repeat("y", 8192), time.Minute).Err(); err != nil {
			t.Fatal("could not seed oversized display")
		}
		peer.AddHook(&trace)
		policy := defaultDisplayPolicy(notes.DB, true)
		policy.UpdateBudget = policy.GetBudget
		view, err := newPreview(notes, cache, policy)
		if err != nil {
			t.Fatal(err)
		}
		trace.reset()
		got, err := view.Show(ctx, 141, func() bool { return true })
		steps := slices.DeleteFunc(trace.takeEvents(), func(step string) bool { return step == "hello" })
		if err != nil || got != before || strings.Join(steps, " ") != "get source set" {
			t.Fatalf("oversized repair: err=%T matching note=%t steps=%v", err, got == before, steps)
		}
		if ttl, err := admin.PTTL(ctx, key).Result(); err != nil || ttl <= 0 || ttl > view.Limit() {
			t.Fatalf("oversized entry was not replaced with a bounded fill: ttl=%v err=%T", ttl, err)
		}
		trace.show(t, ctx, mustPreview(t, notes, peer, true), 141, before, nil, "get")
	})

	cached := Note{Title: "cached", Revision: 9}
	seed := func(t *testing.T, mode string) {
		t.Helper()
		key := displayKey(1, 141)
		env := previewEnvelope{
			Format: 1, Key: key, SampledBeforeMS: time.Now().UnixMilli(),
			Value: displayNote{SpaceID: 1, ID: 141, Visibility: "public", Locale: "ru", Title: cached.Title, Revision: cached.Revision},
		}
		switch mode {
		case "future":
			env.SampledBeforeMS += 60000
		case "expired":
			env.SampledBeforeMS -= horizon
		case "identity":
			env.Value.SpaceID = 2
		}
		data, err := json.Marshal(env)
		if err != nil || witness.Set(ctx, key, data, time.Minute).Err() != nil {
			t.Fatal("cache seed failed")
		}
		trace.reset()
	}
	for _, mode := range []string{"future", "expired", "identity", "untrusted", "late_get", "cancel_get"} {
		t.Run(mode, func(t *testing.T) {
			seed(t, mode)
			view := mustPreview(t, notes, cache, mode != "untrusted")
			switch mode {
			case "untrusted":
				trace.show(t, ctx, view, 141, before, nil, "source")
			case "late_get":
				trace.setAfterGet(func(get context.Context) {
					<-get.Done()
					trace.appendEvent("expired")
				})
				trace.show(t, ctx, view, 141, before, nil, "get expired source")
			case "cancel_get":
				call, stop := context.WithCancel(ctx)
				defer stop()
				trace.setAfterGet(func(context.Context) { stop() })
				trace.show(t, call, view, 141, Note{}, context.Canceled, "get")
			default:
				trace.show(t, ctx, view, 141, before, nil, "get source set")
				trace.show(t, ctx, view, 141, before, nil, "get")
			}
		})
	}

	t.Run("no_cache", func(t *testing.T) {
		trace.reset()
		direct := mustPreview(t, notes, nil, false)
		trace.show(t, ctx, direct, 141, before, nil, "source")
		direct.Invalidate(ctx, 141, EditResult{Revision: 2, Changed: true})
		if len(trace.takeEvents()) != 0 {
			t.Fatal("cache-less invalidation touched Valkey")
		}
	})

	t.Run("permission", func(t *testing.T) {
		seed(t, "valid")
		view := mustPreview(t, notes, cache, true)
		var allowed atomic.Bool
		allowed.Store(true)
		trace.setAfterGet(func(context.Context) { allowed.Store(false) })
		got, err := view.Show(ctx, 141, allowed.Load)
		if got != (Note{}) || err != ErrPermission || allowed.Load() || strings.Join(trace.takeEvents(), " ") != "get" {
			t.Fatal("revocation during GET exposed a display")
		}
		if witness.Del(ctx, displayKey(1, 143)).Err() != nil {
			t.Fatal("could not clear revocation miss key")
		}
		trace.reset()
		view = mustPreview(t, notes, cache, true)
		allowed.Store(true)
		trace.setAfterSelect(func() { allowed.Store(false) })
		got, err = view.Show(ctx, 143, allowed.Load)
		if got != (Note{}) || err != ErrPermission || allowed.Load() || strings.Join(trace.takeEvents(), " ") != "get source" {
			t.Fatal("revocation during SELECT exposed or cached a display")
		}
		if !errors.Is(witness.Get(ctx, displayKey(1, 143)).Err(), goredis.Nil) {
			t.Fatal("revocation during SELECT populated Valkey")
		}
		trace.reset()
		view = mustPreview(t, notes, cache, false)
		allowed.Store(true)
		trace.setAfterSelect(func() { allowed.Store(false) })
		got, err = view.Show(ctx, 141, allowed.Load)
		if got != (Note{}) || err != ErrPermission || allowed.Load() {
			t.Fatal("revocation during untrusted SELECT exposed a display")
		}
		if witness.Del(ctx, displayKey(1, 143)).Err() != nil {
			t.Fatal("could not clear post-SET revocation key")
		}
		trace.reset()
		view = mustPreview(t, notes, cache, true)
		allowed.Store(true)
		trace.setAfterSet(func() { allowed.Store(false) })
		got, err = view.Show(ctx, 143, allowed.Load)
		if got != (Note{}) || err != ErrPermission || allowed.Load() || strings.Join(trace.takeEvents(), " ") != "get source set" {
			t.Fatal("revocation during SET exposed a display")
		}
		if witness.Del(ctx, displayKey(1, 143)).Err() != nil {
			t.Fatal("could not clear post-SET positive control key")
		}
		trace.reset()
		view = mustPreview(t, notes, cache, true)
		var setCompleted atomic.Bool
		allowed.Store(true)
		trace.setAfterSet(func() { setCompleted.Store(true) })
		got, err = view.Show(ctx, 143, allowed.Load)
		if err != nil || got != before || !setCompleted.Load() || strings.Join(trace.takeEvents(), " ") != "get source set" {
			t.Fatal("unchanged permission after SET did not return fresh display")
		}
	})
	t.Run("final_age", func(t *testing.T) {
		seed(t, "valid")
		view := mustPreview(t, notes, cache, true)
		var afterGet atomic.Bool
		trace.setAfterGet(func(context.Context) { afterGet.Store(true) })
		got, err := view.Show(ctx, 141, func() bool {
			if afterGet.Swap(false) {
				time.Sleep(2 * time.Second)
			}
			return true
		})
		if err != nil || got != before || afterGet.Load() || strings.Join(trace.takeEvents(), " ") != "get source set" {
			t.Fatal("entry that expired during reauthorization was not replaced by a fresh source read")
		}
		trace.setAfterGet(nil)
		trace.show(t, ctx, view, 141, before, nil, "get")
	})
	t.Run("admission", func(t *testing.T) {
		seed(t, "valid")
		view := mustPreview(t, notes, cache, true)
		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var calls int
				_, _ = view.Show(ctx, 141, func() bool {
					calls++
					if calls == 2 {
						entered <- struct{}{}
						<-release
					}
					return true
				})
			}()
		}
		<-entered
		<-entered
		trace.takeEvents()
		trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "")
		changed := EditResult{Changed: true, Revision: 10}
		view.Invalidate(ctx, 141, changed)
		if len(trace.takeEvents()) != 0 {
			t.Fatal("saturated slots did not skip Invalidate")
		}
		close(release)
		wg.Wait()
		trace.takeEvents()

		short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		view.Invalidate(short, 141, changed)
		stop()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		view.Invalidate(canceled, 141, changed)
		if len(trace.takeEvents()) > 0 || witness.Get(ctx, displayKey(1, 141)).Err() != nil {
			t.Fatal("cache work escaped its admission budget")
		}
		view.Invalidate(ctx, 141, changed)
		if strings.Join(trace.takeEvents(), " ") != "del" || !errors.Is(witness.Get(ctx, displayKey(1, 141)).Err(), goredis.Nil) {
			t.Fatal("admitted DEL did not run")
		}

		limitedPolicy := defaultDisplayPolicy(notes.DB, true)
		limitedPolicy.SourceRate = rate.Limit(0.001)
		limitedPolicy.SourceBurst = 1
		limited, err := newPreview(notes, cache, limitedPolicy)
		if err != nil {
			t.Fatal(err)
		}
		trace.show(t, ctx, limited, 141, before, nil, "get source set")
		if witness.Del(ctx, displayKey(1, 141)).Err() != nil {
			t.Fatal("could not clear rate test key")
		}
		acquires := reader.Stat().AcquireCount()
		trace.show(t, ctx, limited, 141, Note{}, ErrUnavailable, "get")
		if reader.Stat().AcquireCount() != acquires {
			t.Fatal("source rate refusal occurred after pool checkout")
		}
	})
	t.Run("contention", func(t *testing.T) {
		var gate selectGate
		sharedCfg := writer.Config()
		sharedCfg.MaxConns = 2
		sharedCfg.ConnConfig.Tracer = &gate
		shared, err := pgxpool.NewWithConfig(ctx, sharedCfg)
		if err != nil {
			t.Fatal("shared pool failed")
		}
		defer shared.Close()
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
		deadCache, err := redis.NewClient("notes", redis.Config{
			Address: deadAddr, User: "notes_display", MaxConns: 1,
			PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
		})
		if err != nil {
			t.Fatal("unavailable cache client setup failed")
		}
		defer deadCache.Close()

		cases := []struct {
			name  string
			id    int64
			title string
			op    byte
			view  *Preview
		}{
			{"valkey_unavailable", 144, "contended-outage", 144, mustPreview(t, sharedNotes, deadCache, true)},
			{"no_cache", 145, "contended-nocache", 145, mustPreview(t, sharedNotes, nil, false)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				entered, release := gate.arm()
				type showResult struct {
					note Note
					err  error
				}
				done := make(chan showResult, 1)
				heldAt := time.Now()
				go func() {
					got, err := tc.view.Show(ctx, tc.id, func() bool { return true })
					done <- showResult{note: got, err: err}
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("display read did not reach primary SELECT")
				}
				if shared.Stat().AcquiredConns() != 1 {
					close(release)
					<-done
					t.Fatalf("expected 1 acquired pool connection during held display read, got %d", shared.Stat().AcquiredConns())
				}
				acquires := shared.Stat().AcquireCount()
				if got, err := tc.view.Show(ctx, tc.id, func() bool { return true }); got != (Note{}) || !errors.Is(err, ErrUnavailable) || shared.Stat().AcquireCount() != acquires {
					close(release)
					<-done
					t.Fatalf("second display read breached pool slot cap: got=%+v err=%v", got, err)
				}
				edit := Edit{ID: tc.id, Actor: 7, Expected: 1, Op: [16]byte{tc.op}, Title: tc.title}
				res, err := sharedNotes.Rename(ctx, edit)
				if err != nil || res != (EditResult{Revision: 2, Changed: true}) {
					close(release)
					<-done
					t.Fatalf("write failed on reserved pool connection: res=%+v err=%v", res, err)
				}
				if err := sharedNotes.Check(ctx); err != nil {
					close(release)
					<-done
					t.Fatalf("readiness check failed on reserved pool connection: %v", err)
				}
				if shared.Stat().AcquiredConns() != 1 {
					close(release)
					<-done
					t.Fatalf("expected display read to stay held during write and readiness, got %d", shared.Stat().AcquiredConns())
				}
				holdElapsed := time.Since(heldAt)
				close(release)
				first := <-done
				if first.err != nil {
					if !errors.Is(first.err, context.DeadlineExceeded) || holdElapsed < 400*time.Millisecond {
						t.Fatalf("held display read failed unexpectedly after %v: %v", holdElapsed, first.err)
					}
				} else if first.note != before {
					t.Fatalf("held display read returned unexpected note: %+v", first.note)
				}
				if shared.Stat().AcquiredConns() != 0 {
					t.Fatalf("expected 0 acquired connections after release, got %d", shared.Stat().AcquiredConns())
				}
				got, err := tc.view.Show(ctx, tc.id, func() bool { return true })
				if err != nil || got != (Note{Title: tc.title, Revision: 2}) {
					t.Fatalf("post-release display read did not observe committed revision: got=%+v err=%v", got, err)
				}
			})
		}
	})
	t.Run("stale_source", func(t *testing.T) {
		trace.reset()
		trace.setAfterSet(func() { <-time.After(2 * time.Second) })
		trace.show(t, ctx, mustPreview(t, notes, cache, true), 142, Note{}, ErrUnavailable, "get source set")
	})

	t.Run("pools", func(t *testing.T) {
		singleCfg := writer.Config()
		singleCfg.MaxConns = 1
		singleCfg.ConnConfig.Tracer = &trace
		single, err := pgxpool.NewWithConfig(ctx, singleCfg)
		if err != nil {
			t.Fatal("single pool failed")
		}
		defer single.Close()
		if single.Ping(ctx) != nil {
			t.Fatal("single pool login failed")
		}
		seed(t, "valid")
		view := mustPreview(t, Notes{DB: single, SpaceID: 1}, cache, true)
		busy, err := single.Acquire(ctx)
		if err != nil {
			t.Fatal("could not borrow the database connection")
		}
		defer busy.Release()
		trace.show(t, ctx, view, 141, cached, nil, "get")
		hold := cache.Conn()
		defer hold.Close()
		if hold.Get(ctx, displayKey(1, 141)).Err() != nil {
			t.Fatal("could not borrow the cache connection")
		}
		trace.takeEvents()
		timeouts := cache.PoolStats().Timeouts
		canceled := single.Stat().CanceledAcquireCount()
		trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "get")
		busy.Release()
		trace.show(t, ctx, view, 141, before, nil, "get source")
		if single.Stat().CanceledAcquireCount() != canceled+1 || cache.PoolStats().Timeouts != timeouts+2 {
			t.Fatal("expected one database wait and two cache waits")
		}
	})
}

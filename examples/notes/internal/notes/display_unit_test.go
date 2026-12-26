package notes

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/postgres"
)

type cacheHook struct {
	mu       sync.Mutex
	values   map[string]string
	cmds     []string
	getErr   error
	onGet    func()
	onGetCtx func(context.Context) error
	onSetCtx func(context.Context)
	lastTTL  time.Duration
	setCalls atomic.Int32
}

func (*cacheHook) DialHook(goredis.DialHook) goredis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected network dial in unit test")
	}
}

func (*cacheHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (h *cacheHook) ProcessHook(goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.mu.Lock()
		onGetCtx := h.onGetCtx
		h.mu.Unlock()
		if c, ok := cmd.(*goredis.StringCmd); ok && onGetCtx != nil {
			err := onGetCtx(ctx)
			c.SetErr(err)
			return err
		}
		if cmd.Name() == "set" && h.onSetCtx != nil {
			h.onSetCtx(ctx)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.cmds = append(h.cmds, cmd.Name())
		switch c := cmd.(type) {
		case *goredis.StringCmd:
			if h.onGet != nil {
				h.onGet()
				c.SetErr(context.Canceled)
				return context.Canceled
			}
			if h.getErr != nil {
				c.SetErr(h.getErr)
				return h.getErr
			}
			key, _ := c.Args()[1].(string)
			val, ok := h.values[key]
			if !ok {
				c.SetErr(goredis.Nil)
				return goredis.Nil
			}
			c.SetVal(val)
			return nil
		case *goredis.StatusCmd:
			h.setCalls.Add(1)
			key, _ := c.Args()[1].(string)
			switch v := c.Args()[2].(type) {
			case []byte:
				h.values[key] = string(v)
			case string:
				h.values[key] = v
			}
			if len(c.Args()) >= 5 {
				unit, _ := c.Args()[3].(string)
				if n, ok := c.Args()[4].(int64); ok {
					switch unit {
					case "ex":
						h.lastTTL = time.Duration(n) * time.Second
					case "px":
						h.lastTTL = time.Duration(n) * time.Millisecond
					}
				}
			}
			c.SetVal("OK")
			return nil
		case *goredis.IntCmd:
			key, _ := c.Args()[1].(string)
			var removed int64
			if _, ok := h.values[key]; ok {
				delete(h.values, key)
				removed = 1
			}
			c.SetVal(removed)
			return nil
		default:
			err := errors.New("unexpected command")
			cmd.SetErr(err)
			return err
		}
	}
}

func (h *cacheHook) takeCmds() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.cmds
	h.cmds = nil
	return out
}

func newHookedRedis(t *testing.T) (*goredis.Client, *cacheHook) {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	hook := &cacheHook{values: map[string]string{}}
	client.AddHook(hook)
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client, hook
}

func TestPreviewWithoutCache(t *testing.T) {
	var nilPreview *Preview
	if _, err := nilPreview.Show(t.Context(), 1, func() bool { return true }); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("nil Preview.Show = %v, want ErrUnavailable", err)
	}
	view := NewPreview(Notes{SpaceID: 1}, nil)
	got, err := view.Show(t.Context(), 1, func() bool { return true })
	if err != nil || got != (Note{Title: "local", Revision: 1}) {
		t.Fatalf("cache-bypass show failed: got=%+v err=%v", got, err)
	}
	if _, err := view.Show(t.Context(), 2, func() bool { return true }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	for _, allowed := range []func() bool{nil, func() bool { return false }} {
		if _, err := view.Show(t.Context(), 1, allowed); !errors.Is(err, ErrPermission) {
			t.Fatalf("expected ErrPermission, got %v", err)
		}
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := view.Show(canceled, 1, func() bool { return true }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Show = %v, want context.Canceled", err)
	}
	view.Invalidate(t.Context(), 1, EditResult{Revision: 2, Changed: true})
}

func TestZeroPreviewUsesImmutableNotes(t *testing.T) {
	var view Preview
	allow := func() bool { return true }
	got, err := view.Show(t.Context(), 1, allow)
	if err != nil || got != (Note{Title: "local", Revision: 1}) {
		t.Fatalf("zero Preview.Show = (%+v, %v), want immutable note", got, err)
	}
	if _, err := view.Show(t.Context(), 2, allow); !errors.Is(err, ErrNotFound) {
		t.Fatalf("zero Preview.Show on missing note = %v, want ErrNotFound", err)
	}
}

func TestPreviewCacheAside(t *testing.T) {
	client, hook := newHookedRedis(t)
	var loads atomic.Int32
	var draining atomic.Bool
	want := Note{Title: "draft", Revision: 3}
	view := newPreview(Notes{SpaceID: 1}, client, draining.Load)
	view.load = func(context.Context, int64) (Note, error) {
		loads.Add(1)
		return want, nil
	}
	key := displayKey(1, 42)
	allow := func() bool { return true }

	got, err := view.Show(t.Context(), 42, allow)
	if err != nil || got != want || loads.Load() != 1 || hook.lastTTL != displayTTL {
		t.Fatalf("cold miss: got=%+v err=%v loads=%d ttl=%v", got, err, loads.Load(), hook.lastTTL)
	}
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get", "set"}) {
		t.Fatalf("cold miss cmds = %v, want [get set]", cmds)
	}

	got, err = view.Show(t.Context(), 42, allow)
	if err != nil || got != want || loads.Load() != 1 {
		t.Fatalf("warm hit: got=%+v err=%v loads=%d", got, err, loads.Load())
	}
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get"}) {
		t.Fatalf("warm hit cmds = %v, want [get]", cmds)
	}

	if _, err := view.Show(t.Context(), 42, func() bool { return false }); !errors.Is(err, ErrPermission) {
		t.Fatalf("warm denied = %v, want ErrPermission", err)
	}
	if cmds := hook.takeCmds(); len(cmds) != 0 {
		t.Fatalf("denied request touched cache: %v", cmds)
	}

	var hitChecks int
	if _, err := view.Show(t.Context(), 42, func() bool {
		hitChecks++
		return hitChecks == 1
	}); !errors.Is(err, ErrPermission) {
		t.Fatalf("revocation during warm cache hit = %v, want ErrPermission", err)
	}
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get"}) {
		t.Fatalf("warm revocation cmds = %v, want [get]", cmds)
	}

	for _, bad := range []string{
		"",
		"corrupt",
		`{"id":42,"title":"draft","revision":3,"extra":1}`,
		`{"id":99,"title":"draft","revision":3}`,
		`{"id":42,"title":"","revision":3}`,
		`{"id":42,"title":"draft","revision":0}`,
	} {
		hook.mu.Lock()
		hook.values[key] = bad
		hook.mu.Unlock()
		before := loads.Load()
		got, err = view.Show(t.Context(), 42, allow)
		if err != nil || got != want || loads.Load() != before+1 {
			t.Fatalf("corrupt payload %q: got=%+v err=%v loads=%d", bad, got, err, loads.Load())
		}
		if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get", "set"}) {
			t.Fatalf("corrupt payload %q cmds = %v, want [get set]", bad, cmds)
		}
	}

	hook.mu.Lock()
	hook.getErr = errors.New("valkey unavailable")
	hook.mu.Unlock()
	before := loads.Load()
	got, err = view.Show(t.Context(), 42, allow)
	if err != nil || got != want || loads.Load() != before+1 {
		t.Fatalf("fail-open on cache error: got=%+v err=%v loads=%d", got, err, loads.Load())
	}
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get"}) {
		t.Fatalf("cache error should skip SET, got cmds=%v", cmds)
	}

	reqCtx, cancelReq := context.WithCancel(t.Context())
	hook.mu.Lock()
	hook.getErr = nil
	hook.onGet = cancelReq
	hook.mu.Unlock()
	before = loads.Load()
	if _, err := view.Show(reqCtx, 42, allow); !errors.Is(err, context.Canceled) || loads.Load() != before {
		t.Fatalf("context canceled during cache GET should skip source load: err=%v loads=%d", err, loads.Load()-before)
	}
	hook.mu.Lock()
	hook.onGet = nil
	hook.mu.Unlock()
	hook.takeCmds()

	view.Invalidate(t.Context(), 42, EditResult{Revision: 3, Changed: false})
	if cmds := hook.takeCmds(); len(cmds) != 0 {
		t.Fatalf("unchanged invalidate touched cache: %v", cmds)
	}
	view.Invalidate(t.Context(), 42, EditResult{Revision: 4, Changed: true})
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"del"}) {
		t.Fatalf("changed invalidate cmds = %v, want [del]", cmds)
	}

	draining.Store(true)
	got, err = view.Show(t.Context(), 42, allow)
	if err != nil || got != want {
		t.Fatalf("draining show = (%+v, %v)", got, err)
	}
	view.Invalidate(t.Context(), 42, EditResult{Revision: 5, Changed: true})
	if cmds := hook.takeCmds(); !slices.Equal(cmds, []string{"get"}) {
		t.Fatalf("draining should skip SET and DEL, got cmds=%v", cmds)
	}
}

func TestPreviewSingleflightCoalescingAndCancellation(t *testing.T) {
	t.Run("coalesces_concurrent_misses", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
			defer func() {
				if err := client.Close(); err != nil {
					t.Error(err)
				}
			}()
			hook := &cacheHook{values: map[string]string{}}
			client.AddHook(hook)
			release := make(chan struct{})
			var loads atomic.Int32
			want := Note{Title: "shared", Revision: 5}
			view := NewPreview(Notes{SpaceID: 1}, client)
			view.load = func(context.Context, int64) (Note, error) {
				loads.Add(1)
				<-release
				return want, nil
			}

			type result struct {
				note Note
				err  error
			}
			res1 := make(chan result, 1)
			res2 := make(chan result, 1)
			go func() {
				n, err := view.Show(t.Context(), 7, func() bool { return true })
				res1 <- result{n, err}
			}()
			synctest.Wait()
			go func() {
				n, err := view.Show(t.Context(), 7, func() bool { return true })
				res2 <- result{n, err}
			}()
			synctest.Wait()
			close(release)

			r1, r2 := <-res1, <-res2
			if r1.err != nil || r1.note != want || r2.err != nil || r2.note != want {
				t.Fatalf("coalesced results: r1=%+v r2=%+v", r1, r2)
			}
			if loads.Load() != 1 || hook.setCalls.Load() != 1 {
				t.Fatalf("expected 1 load and 1 SET, got loads=%d sets=%d", loads.Load(), hook.setCalls.Load())
			}
		})
	})

	t.Run("leader_cancel_does_not_cancel_waiter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			var loads atomic.Int32
			want := Note{Title: "resilient", Revision: 2}
			view := NewPreview(Notes{SpaceID: 1}, nil)
			view.load = func(ctx context.Context, _ int64) (Note, error) {
				loads.Add(1)
				select {
				case <-release:
					return want, nil
				case <-ctx.Done():
					return Note{}, ctx.Err()
				}
			}

			leaderCtx, cancelLeader := context.WithCancel(t.Context())
			leaderDone := make(chan error, 1)
			waiterDone := make(chan struct {
				note Note
				err  error
			}, 1)

			go func() {
				_, err := view.Show(leaderCtx, 9, func() bool { return true })
				leaderDone <- err
			}()
			synctest.Wait()
			go func() {
				n, err := view.Show(t.Context(), 9, func() bool { return true })
				waiterDone <- struct {
					note Note
					err  error
				}{n, err}
			}()
			synctest.Wait()
			cancelLeader()
			if err := <-leaderDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled leader = %v, want context.Canceled", err)
			}
			close(release)
			w := <-waiterDone
			if w.err != nil || w.note != want || loads.Load() != 1 {
				t.Fatalf("waiter after leader cancel = %+v loads=%d, want %+v", w, loads.Load(), want)
			}
		})
	})

	t.Run("waiter_cancel_and_revocation_during_flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			want := Note{Title: "guarded", Revision: 4}
			view := NewPreview(Notes{SpaceID: 1}, nil)
			view.load = func(context.Context, int64) (Note, error) {
				<-release
				return want, nil
			}

			var allowRevoked atomic.Bool
			allowRevoked.Store(true)

			leaderDone := make(chan error, 1)
			waiterDone := make(chan error, 1)
			revokedDone := make(chan error, 1)

			go func() {
				got, err := view.Show(t.Context(), 11, func() bool { return true })
				if err == nil && got != want {
					err = errors.New("wrong note")
				}
				leaderDone <- err
			}()
			synctest.Wait()

			waiterCtx, cancelWaiter := context.WithCancel(t.Context())
			go func() {
				_, err := view.Show(waiterCtx, 11, func() bool {
					if waiterCtx.Err() != nil {
						t.Error("canceled waiter rechecked permission")
					}
					return true
				})
				waiterDone <- err
			}()
			go func() {
				_, err := view.Show(t.Context(), 11, allowRevoked.Load)
				revokedDone <- err
			}()
			synctest.Wait()

			cancelWaiter()
			if err := <-waiterDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled waiter = %v, want context.Canceled", err)
			}
			allowRevoked.Store(false)
			close(release)

			if err := <-leaderDone; err != nil {
				t.Fatalf("leader failed: %v", err)
			}
			if err := <-revokedDone; !errors.Is(err, ErrPermission) {
				t.Fatalf("revoked caller = %v, want ErrPermission", err)
			}
		})
	})

	t.Run("revocation_hides_not_found_from_flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			view := NewPreview(Notes{SpaceID: 1}, nil)
			view.load = func(context.Context, int64) (Note, error) {
				<-release
				return Note{}, ErrNotFound
			}
			var allow atomic.Bool
			allow.Store(true)
			done := make(chan error, 1)
			go func() {
				_, err := view.Show(t.Context(), 12, allow.Load)
				done <- err
			}()
			synctest.Wait()
			allow.Store(false)
			close(release)
			if err := <-done; !errors.Is(err, ErrPermission) {
				t.Fatalf("revoked caller on ErrNotFound = %v, want ErrPermission", err)
			}
		})
	})

	t.Run("wait_drains_detached_flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			type requestKey struct{}
			const requestValue = "preview"
			const loadTime = 400 * time.Millisecond
			const requestTimeout = 10 * time.Millisecond

			client, hook := newHookedRedis(t)
			writeStarted := make(chan struct{})
			releaseWrite := make(chan struct{})
			hook.onSetCtx = func(ctx context.Context) {
				deadline, _ := ctx.Deadline()
				if got := time.Until(deadline); got != writeTimeout || ctx.Value(requestKey{}) != requestValue {
					t.Errorf("cache write context: timeout=%v, request value=%v", got, ctx.Value(requestKey{}))
				}
				close(writeStarted)
				select {
				case <-releaseWrite:
				case <-ctx.Done():
					t.Errorf("cache write stopped: %v", ctx.Err())
				}
			}
			view := NewPreview(Notes{SpaceID: 1}, client)
			view.load = func(ctx context.Context, _ int64) (Note, error) {
				deadline, _ := ctx.Deadline()
				if got := time.Until(deadline); got != sourceTimeout || ctx.Value(requestKey{}) != requestValue {
					t.Errorf("source context: timeout=%v, request value=%v", got, ctx.Value(requestKey{}))
				}
				time.Sleep(loadTime)
				return Note{Title: "detached", Revision: 1}, nil
			}
			callerCtx, cancel := context.WithTimeout(context.WithValue(t.Context(), requestKey{}, requestValue), requestTimeout)
			defer cancel()
			showDone := make(chan error, 1)
			go func() {
				_, err := view.Show(callerCtx, 13, func() bool { return true })
				showDone <- err
			}()
			if err := <-showDone; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("timed-out caller = %v, want context.DeadlineExceeded", err)
			}
			waitDone := make(chan struct{})
			go func() {
				view.Wait()
				close(waitDone)
			}()
			synctest.Wait()
			select {
			case <-waitDone:
				t.Fatal("Wait returned while detached singleflight load was still running")
			default:
			}
			<-writeStarted
			synctest.Wait()
			select {
			case <-waitDone:
				t.Fatal("Wait returned while detached cache write was still running")
			default:
			}
			close(releaseWrite)
			<-waitDone
		})
	})

	t.Run("source_and_get_timeouts_bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
			defer func() {
				if err := client.Close(); err != nil {
					t.Error(err)
				}
			}()
			var getExpired atomic.Bool
			hook := &cacheHook{values: map[string]string{}}
			hook.onGetCtx = func(ctx context.Context) error {
				<-ctx.Done()
				getExpired.Store(true)
				return ctx.Err()
			}
			client.AddHook(hook)
			view := NewPreview(Notes{SpaceID: 1}, client)
			view.load = func(ctx context.Context, _ int64) (Note, error) {
				<-ctx.Done()
				return Note{}, ctx.Err()
			}
			start := time.Now()
			_, err := view.Show(t.Context(), 14, func() bool { return true })
			elapsed := time.Since(start)
			if !getExpired.Load() || !errors.Is(err, context.DeadlineExceeded) || elapsed != getTimeout+sourceTimeout {
				t.Fatalf("bounded timeouts: getExpired=%t err=%v elapsed=%v, want %v", getExpired.Load(), err, elapsed, getTimeout+sourceTimeout)
			}
		})
	})
}

func TestNotesCheckAndNilAllowedFailClosed(t *testing.T) {
	if err := (Notes{SpaceID: 1}).Check(t.Context()); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Notes{DB: nil}.Check = %v, want ErrTarget", err)
	}

	cfg := Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:8080",
		TimeoutMillis: 1600,
		MaxBytes:      4096,
		MaxConcurrent: 32,
	}
	if s, err := NewServiceContext(cfg, 1, 7, nil); s != nil || !errors.Is(err, ErrPermission) {
		t.Fatalf("NewServiceContext(nil allowed) = (%v, %v), want (nil, ErrPermission)", s, err)
	}
}

//go:build data

package repository

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"example.org/library/internal/platform/postgres"
	"example.org/library/internal/platform/redis"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

type previewTrace struct {
	reader      *pgxpool.Pool
	events      []string
	startedMS   int64
	afterSelect func()
	afterGet    func(context.Context)
	afterSet    func()
}

func (p *previewTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	p.startedMS = time.Now().UnixMilli()
	p.events = append(p.events, "source")
	return ctx
}

func (p *previewTrace) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err == nil && data.CommandTag.Select() && p.afterSelect != nil {
		run := p.afterSelect
		p.afterSelect = nil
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
			p.events = append(p.events, "lease")
		}
		p.events = append(p.events, name)
		err := next(ctx, cmd)
		if name == "get" && err == nil && p.afterGet != nil {
			p.afterGet(ctx)
		}
		if name == "set" && err == nil && p.afterSet != nil {
			p.afterSet()
		}
		return err
	}
}

func (p *previewTrace) show(t *testing.T, ctx context.Context, v *Preview, id int64, want Note, wantErr error, events string) {
	t.Helper()
	got, err := v.Show(ctx, id, func() bool { return true })
	if got != want || !errors.Is(err, wantErr) || strings.Join(p.events, " ") != events {
		t.Fatalf("unexpected display outcome %s, matching note=%t, observed steps=%v", outcome(err), got == want, p.events)
	}
	p.events = nil
}

func TestPreview(t *testing.T) {
	const horizon = 1949
	const sample = 10000
	if displayLimitMS != horizon || fresh(0, 0) || fresh(sample+1, sample) || !fresh(sample, sample) ||
		!fresh(sample, sample+horizon-1) || fresh(sample, sample+horizon) {
		t.Fatal("expected a positive sample aged zero through 1948 milliseconds")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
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
	if _, err := observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(140,142) id`); err != nil {
		t.Fatal("could not seed display cases")
	}
	var trace previewTrace
	cfg.ConnConfig.Tracer = &trace
	reader, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("reader pool failed")
	}
	defer reader.Close()
	if writer.Ping(ctx) != nil || reader.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	notes := Notes{DB: reader, SpaceID: 1}
	newCache := func() *goredis.Client {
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
	cache, witness := newCache(), newCache()
	if cache.Del(ctx, displayKey(1, 142)).Err() != nil {
		t.Fatal("cache setup failed")
	}
	trace = previewTrace{reader: reader}
	cache.AddHook(&trace)
	before := Note{Title: "before", Revision: 1}
	after := Note{Title: "after", Revision: 2}

	t.Run("late_set", func(t *testing.T) {
		key := displayKey(1, 140)
		if witness.Set(ctx, key, "", time.Minute).Err() != nil {
			t.Fatal("could not seed an empty display")
		}
		edit := Edit{ID: 140, Actor: 7, Expected: 1, Op: [16]byte{140}, Title: "after"}
		editor := Notes{DB: writer, SpaceID: 1}
		view := NewPreview(notes, cache, true)
		trace.afterSelect = func() {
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
		}
		start := time.Now().UnixMilli()
		trace.show(t, ctx, view, 140, before, nil, "get source del set")
		raw, err := witness.Get(ctx, key).Bytes()
		var entry displayEntry
		if err != nil || json.Unmarshal(raw, &entry) != nil || entry.Revision != 1 || entry.Title != "before" ||
			entry.SampledBeforeMS < start || entry.SampledBeforeMS > trace.startedMS {
			t.Fatal("late fill lost the original value or source timestamp")
		}
		replay, err := editor.Rename(ctx, edit)
		if err != nil || replay != (EditResult{Revision: 2}) {
			t.Fatal("expected the original receipt")
		}
		view.Invalidate(ctx, edit.ID, replay)
		trace.show(t, ctx, view, 140, before, nil, "get")
		if got, err := notes.Get(ctx, 140); err != nil || got != after {
			t.Fatal("authoritative read followed the late fill")
		}
	})

	cached := Note{Title: "cached", Revision: 9}
	seed := func(t *testing.T, mode string) {
		t.Helper()
		entry := displayEntry{Format: 1, SpaceID: 1, ID: 141, Visibility: "public", Locale: "ru",
			Title: cached.Title, Revision: cached.Revision, SampledBeforeMS: time.Now().UnixMilli()}
		switch mode {
		case "future":
			entry.SampledBeforeMS += 60000
		case "expired":
			entry.SampledBeforeMS -= horizon
		case "identity":
			entry.SpaceID = 2
		}
		data, err := json.Marshal(entry)
		if err != nil || witness.Set(ctx, displayKey(1, 141), data, time.Minute).Err() != nil {
			t.Fatal("cache seed failed")
		}
		trace = previewTrace{reader: reader}
	}
	for _, mode := range []string{"future", "expired", "identity", "untrusted", "late_get", "cancel_get"} {
		t.Run(mode, func(t *testing.T) {
			seed(t, mode)
			view := NewPreview(notes, cache, mode != "untrusted")
			switch mode {
			case "untrusted":
				trace.show(t, ctx, view, 141, before, nil, "source")
			case "late_get":
				trace.afterGet = func(get context.Context) {
					<-get.Done()
					trace.events = append(trace.events, "expired")
				}
				trace.show(t, ctx, view, 141, before, nil, "get expired source")
			case "cancel_get":
				call, stop := context.WithCancel(ctx)
				defer stop()
				trace.afterGet = func(context.Context) { stop() }
				trace.show(t, call, view, 141, Note{}, context.Canceled, "get")
			default:
				trace.show(t, ctx, view, 141, before, nil, "get source set")
				trace.show(t, ctx, view, 141, before, nil, "get")
			}
		})
	}

	t.Run("permission", func(t *testing.T) {
		seed(t, "valid")
		view := NewPreview(notes, cache, true)
		allowed := true
		trace.afterGet = func(context.Context) { allowed = false }
		got, err := view.Show(ctx, 141, func() bool { return allowed })
		if got != (Note{}) || err != ErrPermission || allowed || strings.Join(trace.events, " ") != "get" {
			t.Fatal("revocation during GET exposed a display")
		}
		seed(t, "valid")
		view = NewPreview(notes, cache, false)
		allowed = true
		trace.afterSelect = func() { allowed = false }
		got, err = view.Show(ctx, 141, func() bool { return allowed })
		if got != (Note{}) || err != ErrPermission || allowed {
			t.Fatal("revocation during SELECT exposed a display")
		}
	})
	t.Run("final_age", func(t *testing.T) {
		seed(t, "valid")
		view := NewPreview(notes, cache, true)
		recheck := 0
		got, err := view.Show(ctx, 141, func() bool {
			recheck++
			if recheck == 1 {
				time.Sleep(2 * time.Second)
			}
			return true
		})
		if err != nil || got != before || recheck != 2 || strings.Join(trace.events, " ") != "get source set" {
			t.Fatal("entry that expired during reauthorization was not replaced by a fresh source read")
		}
	})
	t.Run("admission", func(t *testing.T) {
		seed(t, "valid")
		view := NewPreview(notes, cache, true)
		for range 2 {
			if !view.slots.TryBorrow() {
				t.Fatal("missing display slots")
			}
		}
		trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "")
		changed := EditResult{Changed: true, Revision: 10}
		view.Invalidate(ctx, 141, changed)
		_ = view.slots.Return()
		_ = view.slots.Return()
		short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		view.Invalidate(short, 141, changed)
		stop()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		view.Invalidate(canceled, 141, changed)
		if len(trace.events) > 0 || witness.Get(ctx, displayKey(1, 141)).Err() != nil {
			t.Fatal("cache work escaped its admission budget")
		}
		view.Invalidate(ctx, 141, changed)
		if strings.Join(trace.events, " ") != "del" || !errors.Is(witness.Get(ctx, displayKey(1, 141)).Err(), goredis.Nil) {
			t.Fatal("admitted DEL did not run")
		}
		trace.events = nil
		view.starts = rate.NewLimiter(0, 0)
		acquires := reader.Stat().AcquireCount()
		trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "get")
		if reader.Stat().AcquireCount() != acquires {
			t.Fatal("source rate refusal occurred after pool checkout")
		}
	})
	t.Run("stale_source", func(t *testing.T) {
		trace = previewTrace{reader: reader, afterSet: func() { <-time.After(2 * time.Second) }}
		trace.show(t, ctx, NewPreview(notes, cache, true), 142, Note{}, ErrUnavailable, "get source set")
	})

	t.Run("pools", func(t *testing.T) {
		seed(t, "valid")
		view := NewPreview(notes, cache, true)
		busy, err := reader.Acquire(ctx)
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
		trace.events = nil
		timeouts := cache.PoolStats().Timeouts
		canceled := reader.Stat().CanceledAcquireCount()
		trace.show(t, ctx, view, 141, Note{}, ErrUnavailable, "get")
		busy.Release()
		trace.show(t, ctx, view, 141, before, nil, "get source")
		if reader.Stat().CanceledAcquireCount() != canceled+1 || cache.PoolStats().Timeouts != timeouts+2 {
			t.Fatal("expected one database wait and two cache waits")
		}
	})
}

package notes

import (
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/redis/display"
	local "example.com/backend/internal/platform/runtime"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPreviewWithoutCache(t *testing.T) {
	if p, err := NewPreview(Notes{SpaceID: 1}, nil, true); p != nil || !errors.Is(err, display.ErrConfig) {
		t.Fatalf("expected TrustedClock without cache to fail closed, got preview=%v err=%v", p != nil, err)
	}
	view, err := NewPreview(Notes{SpaceID: 1}, nil, false)
	if err != nil || view.Limit() != 1949*time.Millisecond {
		t.Fatalf("expected cache-bypass preview with 1949ms horizon, got limit=%v err=%v", view.Limit(), err)
	}
	got, err := view.Show(t.Context(), 1, func() bool { return true })
	if err != nil || got != (Note{Title: "local", Revision: 1}) {
		t.Fatalf("cache-bypass show failed: got=%+v err=%v", got, err)
	}
	if _, err := view.Show(t.Context(), 2, func() bool { return true }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if _, err := view.Show(t.Context(), 1, func() bool { return false }); !errors.Is(err, ErrPermission) {
		t.Fatalf("expected ErrPermission, got %v", err)
	}
	view.Invalidate(t.Context(), 1, EditResult{Revision: 2, Changed: true})
}

func TestServiceContextRejectsTrustedClockWithoutCache(t *testing.T) {
	cfg := Config{
		Config: local.Config{
			Profile:       "local",
			ListenOn:      "127.0.0.1:8080",
			TimeoutMillis: 1600,
			MaxBytes:      4096,
			MaxConcurrent: 32,
		},
		TrustedClock: true,
	}
	if s, err := NewServiceContext(cfg, 1, 7, func() bool { return true }); s != nil || !errors.Is(err, display.ErrConfig) {
		t.Fatalf("expected ErrConfig when TrustedClock is true without Cache, got ctx=%v err=%v", s != nil, err)
	}
}

func TestDisplayKeyNamespace(t *testing.T) {
	if got := displayKey(1, 42); got != "local:notes:display:v2:1:public:ru:42" {
		t.Fatalf("expected v2 display key namespace, got %q", got)
	}
}

func TestDisplaySlotsByPoolSize(t *testing.T) {
	if got := displaySlots(nil); got != 2 {
		t.Fatalf("expected 2 slots without postgres pool, got %d", got)
	}
	cases := []struct {
		maxConns int32
		want     int
	}{
		{1, 1},
		{2, 1},
		{3, 1},
		{4, 2},
		{8, 2},
	}
	for _, tc := range cases {
		cfg, err := pgxpool.ParseConfig("postgres://notes_app@127.0.0.1:1/notes")
		if err != nil {
			t.Fatal(err)
		}
		cfg.MaxConns = tc.maxConns
		cfg.MinConns = 0
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		got := displaySlots(pool)
		if got != tc.want {
			t.Fatalf("MaxConns=%d: expected %d display slots, got %d", tc.maxConns, tc.want, got)
		}
		if tc.maxConns >= 2 && got >= int(tc.maxConns) {
			t.Fatalf("MaxConns=%d: display slots %d leave no headroom for writes or readiness", tc.maxConns, got)
		}
		if p := defaultDisplayPolicy(pool, false); p.MaxInFlight != tc.want {
			t.Fatalf("MaxConns=%d: policy MaxInFlight=%d, want %d", tc.maxConns, p.MaxInFlight, tc.want)
		}
	}
}

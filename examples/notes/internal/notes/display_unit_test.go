package notes_test

import (
	"errors"
	"testing"
	"time"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis/display"
)

func TestPreviewWithoutCache(t *testing.T) {
	if p, err := notes.NewPreview(notes.Notes{SpaceID: 1}, nil, true); p != nil || !errors.Is(err, display.ErrConfig) {
		t.Fatalf("expected TrustedClock without cache to fail closed, got preview=%v err=%v", p != nil, err)
	}
	view, err := notes.NewPreview(notes.Notes{SpaceID: 1}, nil, false)
	if err != nil || view.Limit() != 1949*time.Millisecond {
		t.Fatalf("expected cache-bypass preview with 1949ms horizon, got limit=%v err=%v", view.Limit(), err)
	}
	got, err := view.Show(t.Context(), 1, func() bool { return true })
	if err != nil || got != (notes.Note{Title: "local", Revision: 1}) {
		t.Fatalf("cache-bypass show failed: got=%+v err=%v", got, err)
	}
	if _, err := view.Show(t.Context(), 2, func() bool { return true }); !errors.Is(err, notes.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if _, err := view.Show(t.Context(), 1, func() bool { return false }); !errors.Is(err, notes.ErrPermission) {
		t.Fatalf("expected ErrPermission, got %v", err)
	}
	view.Invalidate(t.Context(), 1, notes.EditResult{Revision: 2, Changed: true})
}

func TestServiceContextRejectsTrustedClockWithoutCache(t *testing.T) {
	cfg := notes.Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:8080",
		TimeoutMillis: 1600,
		MaxBytes:      4096,
		MaxConcurrent: 32,
		TrustedClock:  true,
	}
	if s, err := notes.NewServiceContext(cfg, 1, 7, func() bool { return true }); s != nil || !errors.Is(err, display.ErrConfig) {
		t.Fatalf("expected ErrConfig when TrustedClock is true without Cache, got ctx=%v err=%v", s != nil, err)
	}
}

func TestNotesCheckAndNilAllowedFailClosed(t *testing.T) {
	if err := (notes.Notes{SpaceID: 1}).Check(t.Context()); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Notes{DB: nil}.Check = %v, want ErrTarget", err)
	}

	cfg := notes.Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:8080",
		TimeoutMillis: 1600,
		MaxBytes:      4096,
		MaxConcurrent: 32,
	}
	if s, err := notes.NewServiceContext(cfg, 1, 7, nil); s != nil || !errors.Is(err, notes.ErrPermission) {
		t.Fatalf("NewServiceContext(nil allowed) = (%v, %v), want (nil, ErrPermission)", s, err)
	}
}

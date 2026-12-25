package notes

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"

	"example.com/backend/internal/platform/redis/display"
)

const (
	displayAge          = 2 * time.Second
	clockError          = 25 * time.Millisecond
	displayBytes        = 4096
	getBudget           = 120 * time.Millisecond
	sourceBudget        = 150 * time.Millisecond
	updateBudget        = 30 * time.Millisecond
	defaultDisplaySlots = 2
)

type Preview struct {
	notes Notes
	cache *display.Cache[displayNote]
}

var ErrPermission = errors.New("display permission denied")

type displayNote struct {
	SpaceID    int64  `json:"space_id"`
	ID         int64  `json:"id"`
	Visibility string `json:"visibility"`
	Locale     string `json:"locale"`
	Title      string `json:"title"`
	Revision   int64  `json:"revision"`
}

func displayKey(space, id int64) string {
	return fmt.Sprintf("local:notes:display:v2:%d:public:ru:%d", space, id)
}

func displaySlots(db *pgxpool.Pool) int {
	if db == nil {
		return defaultDisplaySlots
	}
	return max(1, min(defaultDisplaySlots, int(db.Stat().MaxConns())/2))
}

func defaultDisplayPolicy(db *pgxpool.Pool, trustedClock bool) display.Policy {
	return display.Policy{
		Operation:    "notes display",
		MaxAge:       displayAge,
		ClockError:   clockError,
		TrustedClock: trustedClock,
		MaxBytes:     displayBytes,
		GetBudget:    getBudget,
		SourceBudget: sourceBudget,
		UpdateBudget: updateBudget,
		MaxInFlight:  displaySlots(db),
		SourceRate:   rate.Limit(20),
		SourceBurst:  2,
	}
}

func NewPreview(notes Notes, cache *redis.Client, trustedClock bool) (*Preview, error) {
	return newPreview(notes, cache, defaultDisplayPolicy(notes.DB, trustedClock))
}

func newPreviewWithDraining(notes Notes, cache *redis.Client, trustedClock bool, draining func() bool) (*Preview, error) {
	policy := defaultDisplayPolicy(notes.DB, trustedClock)
	policy.Draining = draining
	return newPreview(notes, cache, policy)
}

func newPreview(notes Notes, cache *redis.Client, policy display.Policy) (*Preview, error) {
	store, err := display.New(cache, policy, display.Codec[displayNote]{
		Format: 1,
		Validate: func(key string, v displayNote) bool {
			return v.SpaceID > 0 && v.SpaceID == notes.SpaceID && v.ID > 0 && key == displayKey(v.SpaceID, v.ID) &&
				v.Visibility == "public" && v.Locale == "ru" && v.Revision > 0 && validTitle(v.Title)
		},
	})
	if err != nil {
		return nil, err
	}
	return &Preview{notes: notes, cache: store}, nil
}

func (p *Preview) Limit() time.Duration {
	if p == nil {
		return 0
	}
	return p.cache.Limit()
}

func (p *Preview) Show(ctx context.Context, id int64, allowed func() bool) (Note, error) {
	if p == nil {
		return Note{}, ErrUnavailable
	}
	authorize := func(context.Context) error {
		if allowed == nil || !allowed() {
			return ErrPermission
		}
		return nil
	}
	got, found, err := p.cache.Get(ctx, displayKey(p.notes.SpaceID, id), authorize, func(ctx context.Context) (displayNote, bool, error) {
		note, err := p.notes.Get(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return displayNote{}, false, nil
		}
		if err != nil {
			return displayNote{}, false, err
		}
		return displayNote{
			SpaceID: p.notes.SpaceID, ID: id, Visibility: "public", Locale: "ru",
			Title: note.Title, Revision: note.Revision,
		}, true, nil
	})
	if errors.Is(err, display.ErrUnavailable) {
		return Note{}, ErrUnavailable
	}
	if err != nil {
		return Note{}, err
	}
	if !found {
		return Note{}, ErrNotFound
	}
	return Note{Title: got.Title, Revision: got.Revision}, nil
}

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if p == nil || !result.Changed {
		return
	}
	p.cache.Invalidate(ctx, displayKey(p.notes.SpaceID, id))
}

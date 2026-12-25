package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const (
	displayTTL    = 2 * time.Second
	getTimeout    = 120 * time.Millisecond
	sourceTimeout = 450 * time.Millisecond
	writeTimeout  = 90 * time.Millisecond
)

var ErrPermission = errors.New("display permission denied")

type displayNote struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
}

type Preview struct {
	notes    Notes
	cache    *redis.Client
	draining func() bool
	load     func(context.Context, int64) (Note, error)
	group    singleflight.Group
	inFlight sync.WaitGroup
}

func displayKey(space, id int64) string {
	return fmt.Sprintf("local:notes:display:v2:%d:public:ru:%d", space, id)
}

func NewPreview(notes Notes, cache *redis.Client) *Preview {
	return newPreview(notes, cache, nil)
}

func newPreview(notes Notes, cache *redis.Client, draining func() bool) *Preview {
	return &Preview{notes: notes, cache: cache, draining: draining}
}

func (p *Preview) isDraining() bool {
	return p.draining != nil && p.draining()
}

func (p *Preview) Wait() {
	if p != nil {
		p.inFlight.Wait()
	}
}

func (p *Preview) Show(ctx context.Context, id int64, allowed func() bool) (Note, error) {
	if p == nil {
		return Note{}, ErrUnavailable
	}
	if allowed == nil || !allowed() {
		return Note{}, ErrPermission
	}
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	key := displayKey(p.notes.SpaceID, id)
	note, hit, fill := p.getCached(ctx, key, id)
	if hit {
		if !allowed() {
			return Note{}, ErrPermission
		}
		return note, nil
	}
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	fetch := p.notes.Get
	if p.load != nil {
		fetch = p.load
	}
	p.inFlight.Add(1)
	ch := p.group.DoChan(key, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sourceTimeout)
		defer cancel()
		loaded, err := fetch(loadCtx, id)
		if err != nil {
			return Note{}, err
		}
		if fill && p.cache != nil && !p.isDraining() {
			if raw, err := json.Marshal(displayNote{ID: id, Title: loaded.Title, Revision: loaded.Revision}); err == nil {
				setCtx, setCancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
				_ = p.cache.Set(setCtx, key, raw, displayTTL).Err()
				setCancel()
			}
		}
		return loaded, nil
	})
	select {
	case <-ctx.Done():
		go func() {
			<-ch
			p.inFlight.Done()
		}()
		return Note{}, ctx.Err()
	case res := <-ch:
		p.inFlight.Done()
		if err := ctx.Err(); err != nil {
			return Note{}, err
		}
		if !allowed() {
			return Note{}, ErrPermission
		}
		if res.Err != nil {
			return Note{}, res.Err
		}
		loaded, ok := res.Val.(Note)
		if !ok {
			return Note{}, ErrUnavailable
		}
		return loaded, nil
	}
}

func (p *Preview) getCached(ctx context.Context, key string, id int64) (note Note, hit, fill bool) {
	if p.cache == nil {
		return Note{}, false, false
	}
	getCtx, cancel := context.WithTimeout(ctx, getTimeout)
	defer cancel()
	raw, err := p.cache.Get(getCtx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return Note{}, false, true
	}
	if err != nil {
		return Note{}, false, false
	}
	var cached displayNote
	if json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) == nil &&
		cached.ID == id && cached.Revision > 0 && validTitle(cached.Title) {
		return Note{Title: cached.Title, Revision: cached.Revision}, true, false
	}
	return Note{}, false, true
}

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if p == nil || !result.Changed || p.cache == nil || p.isDraining() {
		return
	}
	delCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	_ = p.cache.Del(delCtx, displayKey(p.notes.SpaceID, id)).Err()
}

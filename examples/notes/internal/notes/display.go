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

type cacheDisposition uint8

const (
	cacheBypass cacheDisposition = iota
	cacheRefill
	cacheHit
)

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

// Wait joins shared loads and their cache writes, including work that continues
// after Show returns on cancellation. Call Wait after stopping admission to
// Show and draining its callers.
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
	note, disposition := p.getCached(ctx, key, id)
	if disposition == cacheHit {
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
		if disposition == cacheRefill && !p.isDraining() {
			p.setCached(ctx, key, id, loaded)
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

func (p *Preview) getCached(ctx context.Context, key string, id int64) (Note, cacheDisposition) {
	if p.cache == nil {
		return Note{}, cacheBypass
	}
	getCtx, cancel := context.WithTimeout(ctx, getTimeout)
	defer cancel()
	raw, err := p.cache.Get(getCtx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return Note{}, cacheRefill
	}
	if err != nil {
		return Note{}, cacheBypass
	}
	var cached displayNote
	if json.Unmarshal(raw, &cached, json.RejectUnknownMembers(true)) == nil &&
		cached.ID == id && cached.Revision > 0 && validTitle(cached.Title) {
		return Note{Title: cached.Title, Revision: cached.Revision}, cacheHit
	}
	return Note{}, cacheRefill
}

func (p *Preview) setCached(ctx context.Context, key string, id int64, note Note) {
	raw, err := json.Marshal(displayNote{ID: id, Title: note.Title, Revision: note.Revision})
	if err != nil {
		return
	}
	setCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	_ = p.cache.Set(setCtx, key, raw, displayTTL).Err()
}

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if p == nil || !result.Changed || p.cache == nil || p.isDraining() {
		return
	}
	delCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	_ = p.cache.Del(delCtx, displayKey(p.notes.SpaceID, id)).Err()
}

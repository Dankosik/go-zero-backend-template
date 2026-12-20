package repository

import (
	"context"
	"time"
)

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if !result.Changed || p.cache == nil {
		return
	}
	start := time.Now()
	if !cacheAllowed(ctx, updateBudget) || !p.slots.TryBorrow() {
		displayEvent(ctx, start, "cache_del_skipped")
		return
	}
	defer func() { _ = p.slots.Return() }()
	del, cancel := context.WithTimeout(ctx, updateBudget)
	defer cancel()
	if p.cache.Del(del, displayKey(p.notes.SpaceID, id)).Err() != nil || del.Err() != nil {
		displayEvent(ctx, start, "cache_del_failed")
		return
	}
	displayEvent(ctx, start, "cache_del")
}

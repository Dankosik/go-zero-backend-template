package notes

import "context"

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if p == nil || !result.Changed {
		return
	}
	p.cache.Invalidate(ctx, displayKey(p.notes.SpaceID, id))
}

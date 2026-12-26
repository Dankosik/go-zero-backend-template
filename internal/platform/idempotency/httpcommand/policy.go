package httpcommand

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"
)

type Policy[A any] struct {
	Scopes       []string
	Authenticate func(http.Handler) http.Handler
	Authorize    func(context.Context) (A, error)
	Problem      func(context.Context, http.ResponseWriter, error)
	MaxBytes     int64
}

type grantKey struct{}

type grant[A any] struct {
	policy *Policy[A]
	actor  A
}

func (p *Policy[A]) Route() web.RoutePolicy {
	if p == nil || p.Authorize == nil || p.Problem == nil {
		return web.RoutePolicy{}
	}
	return web.RoutePolicy{Scopes: p.Scopes, Protect: p.protect}
}

func (p *Policy[A]) protect(next http.Handler) http.Handler {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor, err := p.Authorize(r.Context())
		if err != nil {
			p.Problem(r.Context(), w, err)
			return
		}
		ctx := context.WithValue(r.Context(), grantKey{}, grant[A]{policy: p, actor: actor})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
	if p.Authenticate != nil {
		return p.Authenticate(h)
	}
	return h
}

func (p *Policy[A]) Actor(w http.ResponseWriter, r *http.Request) (A, bool) {
	g, ok := r.Context().Value(grantKey{}).(grant[A])
	if !ok || g.policy != p {
		web.Problem(w, http.StatusInternalServerError)
		var zero A
		return zero, false
	}
	return g.actor, true
}

func (p *Policy[A]) JSON[Body, Result any](w http.ResponseWriter, r *http.Request, rawKey string,
	run func(context.Context, A, string, Body) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	actor, ok := p.Actor(w, r)
	if !ok {
		return
	}
	key, err := idempotency.ParseKey(rawKey)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	var body Body
	if !web.Decode(w, r, p.MaxBytes, &body) {
		return
	}
	result, err := run(r.Context(), actor, key, body)
	if err != nil {
		p.Problem(r.Context(), w, err)
		return
	}
	success(w, result)
}

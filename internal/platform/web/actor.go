package web

import (
	"context"
	"net/http"
)

type ActorPolicy[A any] struct {
	Scopes       []string
	Authenticate func(http.Handler) http.Handler
	Authorize    func(context.Context) (A, error)
	Problem      func(context.Context, http.ResponseWriter, error)
}

type grantKey struct{}

type grant[A any] struct {
	policy *ActorPolicy[A]
	actor  A
}

func (p *ActorPolicy[A]) Route() RoutePolicy {
	if p == nil || p.Authorize == nil || p.Problem == nil {
		return RoutePolicy{}
	}
	return RoutePolicy{Scopes: p.Scopes, Protect: p.protect}
}

func (p *ActorPolicy[A]) protect(next http.Handler) http.Handler {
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

func (p *ActorPolicy[A]) RequireActor(w http.ResponseWriter, r *http.Request) (A, bool) {
	g, ok := r.Context().Value(grantKey{}).(grant[A])
	if !ok || g.policy != p {
		Problem(w, http.StatusInternalServerError)
		var zero A
		return zero, false
	}
	return g.actor, true
}

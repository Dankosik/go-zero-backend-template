package httpcommand

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"
)

func RunJSON[A, Body, Result any](p *web.ActorPolicy[A], w http.ResponseWriter, r *http.Request, rawKey string, maxBytes int64,
	run func(context.Context, A, string, Body) (Result, error),
	success func(http.ResponseWriter, Result),
) {
	actor, ok := p.RequireActor(w, r)
	if !ok {
		return
	}
	key, err := idempotency.ParseKey(rawKey)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	var body Body
	if !web.Decode(w, r, maxBytes, &body) {
		return
	}
	result, err := run(r.Context(), actor, key, body)
	if err != nil {
		p.Problem(r.Context(), w, err)
		return
	}
	success(w, result)
}

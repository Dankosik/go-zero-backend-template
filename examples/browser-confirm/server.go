package browserconfirm

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	auth, err := browser.New(cfg, trust, pool, svc.Employees(pool))
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	handler.RegisterHandlers(mux, &svc.ServiceContext{Pool: pool, MaxBytes: c.MaxBytes})
	return web.New(c.Server(), auth.Handler(mux),
		web.WithNoStore(),
		web.WithReady(func(ctx context.Context) bool {
			return svc.Ready(ctx, pool)
		}),
	)
}

package browserconfirm

import (
	"context"

	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"

	"github.com/jackc/pgx/v5/pgxpool"
)

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	auth, err := browser.New(cfg, trust, pool, svc.Employees(pool))
	if err != nil {
		return nil, err
	}
	server, err := web.NewNoStore("browser-confirm", c, func(ctx context.Context) bool {
		return svc.Ready(ctx, pool)
	})
	if err != nil {
		return nil, err
	}
	auth.Register(server.Routes)
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{Pool: pool, MaxBytes: c.MaxBytes})
	return server, nil
}

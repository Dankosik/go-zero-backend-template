package notes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func Main(file string, spaceID, actor int64, allowed func() bool) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	if err := run(file, spaceID, actor, allowed); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "notes listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "notes failed, check local configuration, database readiness and shutdown events")
		}
		os.Exit(1)
	}
}

func run(file string, spaceID, actor int64, allowed func() bool) (err error) {
	var c Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	ctx, err := NewServiceContext(c, spaceID, actor, allowed)
	if err != nil {
		return err
	}
	server, err := web.NewNoStore("notes", c.Config, ctx.Ready)
	if err != nil {
		return errors.Join(err, ctx.Close())
	}
	defer server.Routes.Stop()
	defer func() {
		err = errors.Join(err, ctx.Close())
		slog.Info("notes shutdown", slog.String("phase", "logger_closing"))
	}()
	routes := []rest.Route{{Method: http.MethodPost, Path: "/v1/notes/get", Handler: ctx.get}}
	if ctx.Preview != nil {
		routes = append(routes, rest.Route{Method: http.MethodPost, Path: "/v1/notes/display", Handler: ctx.display})
	}
	if ctx.Notes.DB != nil {
		routes = append(routes, rest.Route{Method: http.MethodPost, Path: "/v1/notes/rename", Handler: ctx.rename})
	}
	server.Routes.AddRoutes(routes)
	if err := server.Serve(context.Background()); err != nil {
		return err
	}
	slog.Info("notes shutdown", slog.String("phase", "users_done"))
	return nil
}

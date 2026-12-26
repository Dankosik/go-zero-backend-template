package notes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	svcCtx, err := newServiceContext(ctx, c, spaceID, actor, allowed, func() bool { return ctx.Err() != nil })
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/get", svcCtx.get)
	mux.HandleFunc("POST /v1/notes/display", svcCtx.display)
	if svcCtx.Notes.DB != nil {
		mux.HandleFunc("POST /v1/notes/rename", svcCtx.rename)
	}
	server, err := web.New(c.Server(), mux, web.WithNoStore(), web.WithReady(svcCtx.Ready))
	if err != nil {
		return errors.Join(err, svcCtx.Close(ctx))
	}
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		err = errors.Join(err, svcCtx.Close(ctx))
		slog.Info("notes shutdown", slog.String("phase", "logger_closing"))
	}()
	if err := server.Serve(ctx); err != nil {
		return err
	}
	// Join work left by canceled display handlers before reporting users_done.
	svcCtx.Preview.Wait()
	slog.Info("notes shutdown", slog.String("phase", "users_done"))
	return nil
}

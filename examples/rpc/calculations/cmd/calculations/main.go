package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/rpc/calculations/internal/logic"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("calculations", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "examples/rpc/calculations/etc/calculations.yaml", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "calculations startup or shutdown failed")
		os.Exit(1)
	}
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "calculations startup or shutdown failed")
		os.Exit(1)
	}
}

func run(file string) (err error) {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c config
	if err := local.Load(file, &c); err != nil {
		return err
	}
	var clients serviceContext
	if err := clients.connect(c); err != nil {
		return err
	}
	calc := logic.Calculator{Rate: clients.rate, Amount: clients.amount}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /final", handler(c.MaxBytes, calc.Final))
	mux.HandleFunc("POST /preview", handler(c.MaxBytes, calc.Preview))
	server, err := web.New(c.Server(), mux, web.WithReady(clients.ready))
	if err != nil {
		return errors.Join(err, clients.close())
	}
	defer func() { err = errors.Join(err, clients.close()) }()
	return server.Serve(runCtx)
}

func handler(limit int64, calculate func(context.Context, string, string) (logic.Result, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Tier      string `json:"tier"`
			ProductID string `json:"product_id"`
		}
		if !web.Decode(w, r, limit, &req) {
			return
		}
		reads, cancel := rpcclient.WithReserve(r.Context(), local.CallerReserve)
		defer cancel()
		result, err := calculate(reads, req.Tier, req.ProductID)
		if err == nil {
			err = r.Context().Err()
		}
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			web.Problem(w, http.StatusGatewayTimeout)
		case errors.Is(err, logic.ErrInvalidRequest):
			web.Problem(w, http.StatusBadRequest)
		case errors.Is(err, logic.ErrInvalidReply):
			web.Problem(w, http.StatusBadGateway)
		case errors.Is(err, logic.ErrUnavailable):
			web.DependencyUnavailable(w)
		case err != nil:
			web.Error(w, err)
		default:
			if result.Missing == "catalog" {
				slog.WarnContext(r.Context(), "degraded response", slog.String("degraded", "catalog_missing"))
			}
			web.JSON(w, http.StatusOK, result, "")
		}
	}
}

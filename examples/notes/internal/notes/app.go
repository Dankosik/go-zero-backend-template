package notes

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"sigs.k8s.io/yaml"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func Main(file string, spaceID, actor int64, allowed func() bool) {
	if err := run(file, spaceID, actor, allowed); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "notes listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "notes failed, check local configuration, database readiness and shutdown events")
		}
		os.Exit(1)
	}
}

func loadConfig(file string) (Config, error) {
	var c Config
	data, err := local.ReadYAML(file, &c)
	if err != nil {
		return Config{}, err
	}
	err = yaml.UnmarshalStrict(data, &c)
	return c, err
}

func run(file string, spaceID, actor int64, allowed func() bool) (err error) {
	c, err := loadConfig(file)
	if err != nil {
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
		logx.Infow("notes shutdown", logx.Field("phase", "logger_closing"))
	}()
	routes := []rest.Route{{Method: http.MethodPost, Path: "/v1/notes/get", Handler: ctx.read(false)}}
	if ctx.Preview != nil {
		routes = append(routes, rest.Route{Method: http.MethodPost, Path: "/v1/notes/display", Handler: ctx.read(true)})
	}
	if ctx.Notes.DB != nil {
		routes = append(routes, rest.Route{Method: http.MethodPost, Path: "/v1/notes/rename", Handler: ctx.rename})
	}
	server.Routes.AddRoutes(routes)
	if err := server.Serve(context.Background()); err != nil {
		return err
	}
	logx.Infow("notes shutdown", logx.Field("phase", "users_done"))
	return nil
}

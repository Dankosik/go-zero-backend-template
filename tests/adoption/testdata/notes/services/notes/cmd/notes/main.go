package main

import (
	"flag"
	"fmt"
	"os"

	"example.org/library/internal/platform/web"
	"example.org/library/services/notes/internal/config"
	"example.org/library/services/notes/internal/handler"
	"example.org/library/services/notes/internal/svc"

	"github.com/zeromicro/go-zero/core/conf"
)

func main() {
	file := flag.String("f", "services/notes/etc/notes.yaml", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "notes failed to start, check local configuration and database readiness")
		os.Exit(1)
	}
}

func run(file string) error {
	var c config.Config
	if err := conf.Load(file, &c); err != nil {
		return err
	}

	const publicSpaceID, fixtureActor = 1, 7
	ctx, err := svc.NewServiceContext(c, publicSpaceID, fixtureActor)
	if err != nil {
		return err
	}
	server, err := web.New("notes", c.Config, ctx.Ready)
	if err != nil {
		ctx.Close()
		return err
	}
	defer server.Stop()
	defer ctx.Close()
	handler.RegisterHandlers(server, ctx)
	server.StartWithOpts(web.Options(c.Config))
	return nil
}

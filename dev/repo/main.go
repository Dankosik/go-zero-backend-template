package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	switch {
	case len(args) == 1 && (args[0] == "list" || args[0] == "build" || args[0] == "linux"):
	case len(args) == 2 && (args[0] == "run" || args[0] == "build" || args[0] == "list" && args[1] == "--json"):
	case (len(args) == 3 || len(args) == 4) && args[0] == "context" && strings.Contains(args[1], "/"):
	default:
		return errors.New("use list [--json], build [S[/C]], run S[/C], linux or context S/C DEST [linux/amd64|linux/arm64]")
	}
	inv, err := discover()
	if err != nil {
		return err
	}
	switch args[0] {
	case "list":
		if len(args) == 2 {
			data, err := json.Marshal(inv)
			if err != nil {
				return err
			}
			_, err = fmt.Println(string(data))
			return err
		}
		for _, t := range inv.Targets {
			if _, err := fmt.Println(t.ID); err != nil {
				return err
			}
		}
		return nil
	case "linux":
		return linux.buildAll(inv)
	case "build":
		if len(args) == 1 {
			return native.buildAll(inv)
		}
	}
	t, err := inv.selectTarget(args[1])
	if err != nil {
		return err
	}
	if args[0] == "context" {
		target := linux
		if len(args) == 4 {
			switch args[3] {
			case "linux/amd64":
			case "linux/arm64":
				target.arch = "arm64"
			default:
				return fmt.Errorf("unsupported image platform %q", args[3])
			}
		}
		return target.imageContext(inv.module, t, args[2])
	}
	if err := native.build(inv.module, t); err != nil {
		return err
	}
	if args[0] == "run" {
		app := native.output + "/" + t.ID + "/app"
		return syscall.Exec(app, []string{app, "-f", t.config()}, os.Environ())
	}
	return nil
}

func (inv inventory) selectTarget(name string) (target, error) {
	id := name
	if !strings.Contains(id, "/") {
		id += "/" + id
	}
	var available []string
	for _, t := range inv.Targets {
		if t.ID == id {
			return t, nil
		}
		available = append(available, t.ID)
	}
	return target{}, fmt.Errorf("unknown target %q, choose %s", name, strings.Join(available, ", "))
}

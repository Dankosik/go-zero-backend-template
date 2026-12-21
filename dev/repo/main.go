package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"

	"example.com/backend/dev/internal/profile"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	switch {
	case len(args) == 1 && args[0] == "boundaries":
		module, err := profile.NativeGo().Command("list", "-m").Output()
		if err != nil {
			return err
		}
		return checkBoundaries(strings.TrimSpace(string(module)))
	case len(args) == 4 && args[0] == "inspect":
		binary, err := inspectImage(args[1], args[2], args[3])
		if err != nil {
			return fmt.Errorf("inspect %s: %w", args[2], err)
		}
		return printJSON(binary)
	case len(args) == 1 && (args[0] == "list" || args[0] == "build" || args[0] == "linux"):
	case len(args) == 2 && (args[0] == "run" || args[0] == "build" || args[0] == "list" && args[1] == "--json"):
	case (len(args) == 3 || len(args) == 4) && args[0] == "context" && strings.Contains(args[1], "/"):
	case len(args) >= 3 && len(args) <= 5 && args[0] == "contexts" && (len(args) != 5 || args[3] == "--plan" || args[3] == "--focus"):
	default:
		return errors.New("use boundaries, list [--json], build [S[/C]], run S[/C], linux, context S/C DEST [PLATFORM], contexts DEST PLATFORM [S[/C] | --plan FILE | --focus FILE] or inspect MODULE S/C DIR")
	}
	inv, err := discover()
	if err != nil {
		return err
	}
	switch args[0] {
	case "list":
		if len(args) == 2 {
			return printJSON(inv)
		}
		return printTargetIDs(inv.Targets)
	case "linux":
		return linux.buildAll(inv)
	case "contexts":
		p, err := imagePlatform(args[2])
		if err != nil {
			return err
		}
		targets, err := inv.imageTargets(args[3:])
		if err != nil {
			return err
		}
		inv.Targets = targets
		return p.imageContexts(inv, args[1])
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
		p := linux
		if len(args) == 4 {
			p, err = imagePlatform(args[3])
			if err != nil {
				return err
			}
		}
		return p.imageContext(inv.module, t, args[2])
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

func printJSON(value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = fmt.Println(string(data))
	return err
}

func printTargetIDs(targets []target) error {
	var ids strings.Builder
	for _, t := range targets {
		ids.WriteString(t.ID)
		ids.WriteByte('\n')
	}
	_, err := fmt.Print(ids.String())
	return err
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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

const module = "example.com/backend/"

func main() {
	for _, target := range [][]string{nil, {"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}} {
		if err := check(target); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func check(target []string) error {
	cmd := exec.CommandContext(context.Background(), "go", "list", "-tags=integration,keycloak", "-deps", "-test",
		"-json=ImportPath,ForTest,Imports,Deps", "./internal/...", "./examples/...")
	cmd.Env = append(os.Environ(), target...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg struct {
			ImportPath string   `json:"ImportPath"`
			ForTest    string   `json:"ForTest"`
			Imports    []string `json:"Imports"`
			Deps       []string `json:"Deps"`
		}
		if err := dec.Decode(&pkg); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		name, _, _ := strings.Cut(pkg.ImportPath, " [")
		if name == pkg.ForTest+"_test" {
			name = pkg.ForTest
		}
		from, ok := strings.CutPrefix(name, module)
		if !ok || strings.HasSuffix(from, ".test") {
			continue
		}
		for _, path := range pkg.Imports {
			imported, _, _ := strings.Cut(path, " [")
			to, ok := strings.CutPrefix(imported, module)
			if ok && forbidden(from, to) {
				return fmt.Errorf("%s imports %s", pkg.ImportPath, path)
			}
		}
		if pkg.ForTest == "" && strings.Contains(from, "/cmd/") && !strings.Contains(from, "/integration/") &&
			!strings.HasSuffix(from, "/cmd/migrate") && !isServingCommand(from) && !isBackgroundCommand(from) {
			return fmt.Errorf("unclassified command %s", name)
		}
		if pkg.ForTest == "" && strings.Contains(from, "/cmd/") && !strings.HasSuffix(from, "/cmd/migrate") {
			for _, dep := range pkg.Deps {
				if strings.HasPrefix(dep, "github.com/pressly/goose/") {
					return fmt.Errorf("%s links %s", name, dep)
				}
			}
		}
		if pkg.ForTest == "" && isServingCommand(from) {
			for _, dep := range pkg.Deps {
				if strings.HasPrefix(dep, "github.com/pressly/goose/") ||
					strings.HasPrefix(dep, "github.com/nats-io/nats.go") ||
					strings.HasPrefix(dep, module+"internal/platform/mail/template") ||
					strings.HasPrefix(dep, module+"internal/platform/mail/worker") ||
					strings.HasPrefix(dep, module+"internal/platform/mail/resend") ||
					strings.HasPrefix(dep, module+"internal/platform/mail/recover") ||
					strings.HasPrefix(dep, module+"examples/payments/worker") ||
					strings.HasPrefix(dep, module+"examples/payments/httpprovider") ||
					strings.HasPrefix(dep, module+"examples/payments/provider") ||
					strings.HasPrefix(dep, module+"examples/payments/recover") {
					return fmt.Errorf("%s links %s", name, dep)
				}
			}
		}
		if pkg.ForTest == "" {
			for _, dep := range pkg.Deps {
				if strings.HasPrefix(dep, "github.com/alicebob/miniredis/") {
					return fmt.Errorf("%s links %s", name, dep)
				}
			}
			for _, path := range pkg.Deps {
				if path == module+"internal/platform/recovery" {
					for _, dep := range pkg.Deps {
						if dep == "github.com/zeromicro/go-zero/core/proc" {
							return fmt.Errorf("%s links %s", name, dep)
						}
					}
				}
			}
		}
	}
}

func isServingCommand(from string) bool {
	if strings.HasSuffix(from, "/cmd/api") || strings.HasSuffix(from, "/producer") {
		return true
	}
	switch from {
	case "examples/notes/cmd/notes",
		"examples/standalone/cmd/standalone",
		"examples/invitations/events/cmd/mail-source",
		"examples/rpc/calculations/cmd/calculations",
		"examples/rpc/catalog/cmd/catalog",
		"examples/rpc/quotes/cmd/quotes",
		"examples/rpc/rates/cmd/rates":
		return true
	default:
		return false
	}
}

func isBackgroundCommand(from string) bool {
	if from == "examples/messaging/audit/cmd/audit" {
		return true
	}
	for _, suffix := range []string{
		"/cmd/worker",
		"/cmd/relay",
		"/cmd/subscriber",
		"-worker",
		"-jobs",
		"-recover",
		"-redrive",
		"-reconcile",
		"-repair",
	} {
		if strings.HasSuffix(from, suffix) {
			return true
		}
	}
	return false
}

func forbidden(from, to string) bool {
	if strings.HasPrefix(from, "internal/platform/") {
		return !strings.HasPrefix(to, "internal/platform/")
	}
	example, ok := strings.CutPrefix(from, "examples/")
	if !ok || strings.Contains(example+"/", "/integration/") {
		return false
	}
	if strings.HasPrefix(to, "tests/") || strings.HasPrefix(to, "dev/") || strings.Contains(to+"/", "/integration/") {
		return true
	}
	owner, _, _ := strings.Cut(example, "/")
	other, _, _ := strings.Cut(strings.TrimPrefix(to, "examples/"), "/")
	return strings.HasPrefix(to, "examples/") && owner != other &&
		!strings.HasPrefix(to, "examples/rpc/gen/") &&
		!strings.HasPrefix(to, "examples/payments/events/gen/")
}

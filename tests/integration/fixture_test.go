//go:build data

package integration_test

import (
	"bytes"
	"go/format"
	"io/fs"
	"os"
	"strings"
	"testing"
	"text/template"
)

func TestNotesFixtureLint(t *testing.T) {
	l := &lab{root: "../..", product: t.TempDir() + "/library"}
	run(t, l.root, "go", "run", "./dev/generator", "new-project", "example.org/library", l.product, "--postgres", "--cache")
	run(t, l.product, "go", "run", "./dev/generator", "add-service", "notes", "api")
	l.installNotes(t, composition{Postgres: true, Cache: true})
	l.lintNotes(t)
}

func (l *lab) lintNotes(t *testing.T) {
	t.Helper()
	run(t, l.product, "go", "vet", "-tags=data", "./services/notes/...")
	run(t, l.product, "golangci-lint", "run", "--timeout=6m", "--build-tags=data", "--output.text.path=stderr", "./services/notes/...")
}

func (l *lab) installNotes(t *testing.T, c composition) {
	t.Helper()
	fixture := os.DirFS(l.root + "/tests/adoption/testdata/notes")
	install := func(path string) {
		t.Helper()
		data, err := fs.ReadFile(fixture, path)
		check(t, err)
		name := strings.TrimPrefix(path, "display/")
		if output, ok := strings.CutSuffix(name, ".tmpl"); ok {
			name = output
			tmpl, err := template.New(path).Parse(string(data))
			check(t, err)
			var b bytes.Buffer
			check(t, tmpl.Execute(&b, c))
			data = b.Bytes()
			if strings.HasSuffix(name, ".go") {
				data, err = format.Source(data)
				check(t, err)
			}
		}
		write(t, l.product+"/"+name, data)
	}

	const contract = "api/http/notes.api.tmpl"
	install(contract)
	run(t, l.product, "go", "run", "./dev/generator", "generate")
	check(t, fs.WalkDir(fixture, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == "display" && !c.Cache || path == "services/notes/migrations" && !c.Postgres {
				return fs.SkipDir
			}
			return nil
		}
		if strings.TrimSuffix(d.Name(), ".tmpl") == "service.profile" || !d.Type().IsRegular() {
			t.Fatalf("invalid fixture %s", path)
		}
		if path == contract || d.Name() == "00003_subtitle.sql" || d.Name() == "verify.sql" {
			return nil
		}
		if !c.Postgres && (strings.HasPrefix(d.Name(), "rename") || d.Name() == "display_test.go" || d.Name() == "servicecontext_test.go" || d.Name() == "invalidate.go") {
			return nil
		}
		install(path)
		return nil
	}))
	if c.Cache {
		run(t, l.product, "go", "mod", "tidy")
	}
}

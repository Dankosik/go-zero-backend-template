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

func (l *lab) installNotes(t *testing.T, cache bool) {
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
			check(t, tmpl.Execute(&b, struct{ Cache bool }{cache}))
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
	run(t, l.product, "just", "generate")
	check(t, fs.WalkDir(fixture, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == "display" && !cache {
				return fs.SkipDir
			}
			return nil
		}
		if strings.TrimSuffix(d.Name(), ".tmpl") == "service.profile" || !d.Type().IsRegular() {
			t.Fatalf("invalid fixture %s", path)
		}
		if path != contract && d.Name() != "00003_subtitle.sql" && d.Name() != "verify.sql" {
			install(path)
		}
		return nil
	}))
	if cache {
		run(t, l.product, "go", "mod", "tidy")
	}
}

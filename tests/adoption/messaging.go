//go:build messaging

package adoption

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"text/template"
)

func InstallMessaging(t *testing.T, product, module string) {
	t.Helper()
	const source = "tests/adoption/testdata/messaging"
	mod, err := exec.CommandContext(t.Context(), "go", "env", "GOMOD").Output()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(strings.TrimSpace(string(mod)))
	fixture := os.DirFS(filepath.Join(root, source))
	rewrite := strings.NewReplacer("example.com/backend/"+source+"/", module+"/", "example.com/backend/", module+"/")
	err = fs.WalkDir(fixture, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == "internal/gen" {
			return fs.SkipDir
		}
		if d.IsDir() || strings.HasSuffix(path, "_test.go") && !strings.Contains(path, "/smoke/") {
			return nil
		}
		if !d.Type().IsRegular() {
			t.Fatalf("unexpected messaging fixture %s", path)
		}
		data, err := fs.ReadFile(fixture, path)
		if err != nil {
			return err
		}
		dst := filepath.Join(product, path)
		if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
			return err
		}
		f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0644)
		if err != nil {
			return err
		}
		if _, err := f.WriteString(rewrite.Replace(string(data))); err != nil {
			_ = f.Close()
			return err
		}
		return f.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	for _, binding := range []struct{ source, config string }{{"api/proto", "buf.gen.yaml.tmpl"}, {"api/events", "buf.events.yaml.tmpl"}} {
		cfg, err := template.ParseFiles(filepath.Join(root, "dev/templates", binding.config))
		if err != nil {
			t.Fatal(err)
		}
		var rendered bytes.Buffer
		owner := struct {
			Module, Name  string
			EventVersions map[string]string
		}{module, "orders", map[string]string{"orders/events/v1/order_drafted.proto": "v1"}}
		if err := cfg.Execute(&rendered, owner); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), "buf", "generate", binding.source, "--template", rendered.String(), "--output", stage)
		cmd.Dir = product
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("generate %s: %v\n%s", binding.source, err, out)
		}
	}
	if err := os.CopyFS(filepath.Join(product, "internal/gen"), os.DirFS(filepath.Join(stage, "internal/gen"))); err != nil {
		t.Fatal(err)
	}
}

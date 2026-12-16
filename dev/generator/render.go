package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/format"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"text/template"
)

func title(name string) string { return strings.ToUpper(name[:1]) + name[1:] }

func (s service) template(name string) ([]byte, error) {
	t, err := template.New(name + ".tmpl").Funcs(template.FuncMap{"title": title}).ParseFiles("dev/templates/" + name + ".tmpl")
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, s); err != nil {
		return nil, err
	}
	if strings.HasSuffix(name, ".go") {
		return format.Source(buf.Bytes())
	}
	return buf.Bytes(), nil
}

func (s service) contract() string {
	if s.Kind == "api" {
		return "api/http/" + s.Name + ".api"
	}
	return "api/proto/" + s.Name + "/v1/" + s.Name + ".proto"
}

func (s service) render(p *plan, previous string) error {
	dir := "services/" + s.Name + "/"
	fresh := previous == ""
	if s.Client != "" {
		peer, _, err := loadProfile(s.Module, s.Client)
		if err != nil || peer.Kind != "rpc" {
			return fmt.Errorf("missing RPC peer %q", s.Client)
		}
		actual, err := os.ReadFile(peer.contract())
		if err != nil {
			return err
		}
		initial, err := peer.template("service.proto")
		if err != nil {
			return err
		}
		s.Remote = bytes.Equal(actual, initial)
	}
	if fresh {
		files := map[string]string{
			"cmd/" + s.Name + "/main.go":     "main.go",
			"etc/" + s.Name + ".yaml":        "service.yaml",
			"internal/config/config.go":      "config.go",
			"internal/svc/servicecontext.go": "context.go",
		}
		if s.Kind == "worker" {
			files = map[string]string{"cmd/" + s.Name + "/main.go": "worker.go", "etc/" + s.Name + ".yaml": "worker.yaml"}
		}
		for path, name := range files {
			data, err := s.template(name)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if err := p.add(dir+path, data, ""); err != nil {
				return err
			}
		}
	}
	if s.Kind != "worker" {
		if err := s.bindings(p, fresh); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return p.add(dir+"service.profile", append(data, '\n'), previous)
}

func (s *service) bindings(p *plan, fresh bool) error {
	src := s.contract()
	var input []byte
	var err error
	if fresh {
		input, err = s.template("service" + filepath.Ext(src))
		if err == nil {
			err = p.add(src, input, "")
		}
	} else {
		input, err = os.ReadFile(src)
	}
	if err != nil {
		return err
	}
	stage, err := os.MkdirTemp("", "foundation-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	stage, err = filepath.EvalSymlinks(stage)
	if err != nil {
		return err
	}
	dir := "services/" + s.Name
	for _, d := range []string{dir, filepath.Dir(src), "internal/gen"} {
		if err := os.MkdirAll(filepath.Join(stage, d), 0755); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(stage, "go.mod"), []byte("module "+s.Module+"\n\ngo 1.27.5\n"), 0644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(stage, src), input, 0644); err != nil {
		return err
	}
	home, err := filepath.Abs("dev/templates/goctl")
	if err != nil {
		return err
	}
	args := []string{"api", "go", "--api", src, "--dir", dir}
	if s.Kind == "rpc" {
		opt := "module=" + s.Module + "/internal/gen"
		args = []string{"rpc", "protoc", src, "--proto_path=api/proto", "--go_out=internal/gen", "--go_opt=" + opt,
			"--go-grpc_out=internal/gen", "--go-grpc_opt=" + opt, "--zrpc_out=" + dir, "--client=false"}
	}
	cmd := exec.Command("goctl", append(args, "--home", home)...)
	cmd.Dir = stage
	work := filepath.Join(stage, "go.work")
	if err := os.WriteFile(work, []byte("go 1.27.5\nuse .\n"), 0600); err != nil {
		return err
	}
	cmd.Env = append(cmd.Environ(), "GOWORK="+work, "HOME="+stage, "TMPDIR="+stage)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("goctl %s: %w\n%s", src, err, out)
	}
	if s.Kind == "rpc" {
		cfg, err := s.template("buf.gen.yaml")
		if err != nil {
			return err
		}
		generate := exec.Command("buf", "generate", "api/proto", "--template", string(cfg))
		generate.Dir = stage
		generate.Env = cmd.Env
		if out, err := generate.CombinedOutput(); err != nil {
			return fmt.Errorf("buf %s: %w\n%s", src, err, out)
		}
	}
	old := s.Generated
	editable := s.Scaffolds
	s.Scaffolds = nil
	s.Generated = map[string]string{}
	err = fs.WalkDir(os.DirFS(stage), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		rel := strings.TrimPrefix(path, dir+"/internal/")
		generated := strings.HasPrefix(path, "internal/gen/"+s.Name+"v1/") || strings.HasPrefix(rel, "server/") || rel == "handler/routes.go" || rel == "types/types.go"
		if !generated && !strings.HasPrefix(rel, "handler/") && !strings.HasPrefix(rel, "logic/") {
			return nil
		}
		if !generated {
			s.Scaffolds = append(s.Scaffolds, path)
			if slices.Contains(editable, path) {
				return nil
			}
		}
		data, err := os.ReadFile(filepath.Join(stage, path))
		if err != nil {
			return err
		}
		if generated {
			s.Generated[path] = digest(data)
			if _, err := os.Lstat(path); os.IsNotExist(err) {
				delete(old, path)
			}
		} else if fresh && rel == "logic/doublelogic.go" {
			data, err = s.template(s.Kind + "-double.go")
			if err != nil {
				return err
			}
		}
		return p.add(path, data, old[path])
	})
	if err != nil {
		return err
	}
	for path := range old {
		if _, ok := s.Generated[path]; !ok {
			return fmt.Errorf("generated output %s would be orphaned, review the contract", path)
		}
	}
	slices.Sort(s.Scaffolds)
	return nil
}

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

	"example.com/backend/dev/internal/profile"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func title(name string) string {
	letters := []byte(name)
	for i, b := range letters {
		if b >= 'a' && b <= 'z' && (i == 0 || name[i-1] >= '0' && name[i-1] <= '9') {
			letters[i] = b - 'a' + 'A'
		}
	}
	return string(letters)
}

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

func (s service) supportsDouble() (bool, error) {
	cmd := exec.Command("buf", "build", "api/proto", "--path", s.contract(), "--as-file-descriptor-set", "-o", "-")
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return false, err
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		return false, err
	}
	files, err := protodesc.NewFiles(&set)
	if err != nil {
		return false, err
	}
	name := protoreflect.FullName(s.Name + ".v1." + title(s.Name) + "Service")
	desc, err := files.FindDescriptorByName(name)
	svc, ok := desc.(protoreflect.ServiceDescriptor)
	if err != nil || !ok {
		return false, fmt.Errorf("expected RPC service %s in %s", name, s.contract())
	}
	m := svc.Methods().ByName("Double")
	if m == nil {
		return false, nil
	}
	in, out := m.Input().Fields().ByName("value"), m.Output().Fields().ByName("result")
	return !m.IsStreamingClient() && !m.IsStreamingServer() &&
		m.Input().Name() == "DoubleRequest" && in != nil && in.HasOptionalKeyword() && in.Kind() == protoreflect.Int32Kind &&
		m.Output().Name() == "DoubleResponse" && out != nil && out.HasOptionalKeyword() && out.Kind() == protoreflect.Int64Kind, nil
}

func eventVersions() (map[string]map[string]string, error) {
	versions := make(map[string]map[string]string)
	err := walkOptional("api/events", func(path string, entry fs.DirEntry) error {
		if entry.IsDir() || !strings.HasSuffix(path, ".proto") {
			return nil
		}
		owner, version, err := profile.EventSource(path)
		if err != nil {
			return err
		}
		if versions[owner] == nil {
			versions[owner] = make(map[string]string)
		}
		versions[owner][strings.TrimPrefix(path, "api/events/")] = version
		return nil
	})
	return versions, err
}

func (s service) render(p *plan, previous string) error {
	dir := "services/" + s.Name + "/"
	fresh := previous == ""
	if s.Client != "" {
		peer, _, err := loadProfile(s.Module, s.Client)
		if err != nil || peer.Kind != "rpc" {
			return fmt.Errorf("missing RPC peer %q", s.Client)
		}
		if fresh {
			s.Remote, err = peer.supportsDouble()
			if err != nil {
				return err
			}
			if !s.Remote {
				fmt.Printf("%s has a custom contract. Double stays local. Use ServiceContext.Peer for your own operation.\n", peer.Name)
			}
		}
	}
	if fresh {
		if err := s.scaffold(p); err != nil {
			return err
		}
	}
	if s.Kind != "worker" || len(s.EventVersions) != 0 || len(s.Generated) != 0 {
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
	if s.Kind != "worker" {
		if err := s.stageService(p, stage, dir, fresh); err != nil {
			return err
		}
	}
	if len(s.EventVersions) != 0 {
		cfg, err := s.template("buf.events.yaml")
		if err != nil {
			return err
		}
		generate := exec.Command("buf", "generate", "api/events", "--path", "api/events/"+s.Name, "--template", string(cfg), "--output", stage)
		generate.Env = append(generate.Environ(), "HOME="+stage, "TMPDIR="+stage)
		if out, err := generate.CombinedOutput(); err != nil {
			return fmt.Errorf("buf events %s: %w\n%s", s.Name, err, out)
		}
	}
	return s.collectBindings(p, stage, dir, fresh)
}

func (s service) stageService(p *plan, stage, dir string, fresh bool) error {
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
	return s.runBindingTools(stage, src, dir)
}

func (s service) runBindingTools(stage, src, dir string) error {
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
	if s.Kind != "rpc" {
		return nil
	}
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
	return nil
}

func (s *service) collectBindings(p *plan, stage, dir string, fresh bool) error {
	old := s.Generated
	editable := s.Scaffolds
	wire := "internal/gen/" + s.Name + "v1"
	s.Scaffolds = nil
	s.Generated = map[string]string{}
	err := fs.WalkDir(os.DirFS(stage), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		rel := strings.TrimPrefix(path, dir+"/internal/")
		generated := strings.HasPrefix(path, wire+"/") ||
			strings.HasPrefix(path, "internal/gen/events/"+s.Name+"/") ||
			strings.HasPrefix(rel, "server/") || rel == "handler/routes.go" || rel == "types/types.go"
		if !generated {
			if !strings.HasPrefix(rel, "handler/") && !strings.HasPrefix(rel, "logic/") {
				return nil
			}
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
	validate := func(path string, entry fs.DirEntry) error {
		if !entry.IsDir() && strings.HasSuffix(path, ".go") && s.Generated[path] == "" {
			return fmt.Errorf("unexpected generated output %s, review the contract", path)
		}
		return nil
	}
	if s.Kind == "rpc" {
		if err := walkOptional(wire, validate); err != nil {
			return err
		}
	}
	return walkOptional("internal/gen/events/"+s.Name, validate)
}

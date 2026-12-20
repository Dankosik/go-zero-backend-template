package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"example.com/backend/dev/internal/profile"

	"gopkg.in/yaml.v2"
)

func (s *service) configure(options []string, installed map[string]bool) error {
	for _, option := range options {
		if peer, ok := strings.CutPrefix(option, "--rpc-client="); ok {
			if peer == "" || s.Client != "" {
				return errors.New("expected one --rpc-client=name")
			}
			s.Client = peer
		} else if key, ok := strings.CutPrefix(option, "--"); ok {
			s.Features = append(s.Features, key)
		} else {
			return errors.New("expected a service option")
		}
	}
	slices.Sort(s.Features)
	if err := s.Validate(); err != nil {
		return err
	}
	return s.checkSelection(installed)
}

func (s service) checkSelection(installed map[string]bool) error {
	for _, key := range s.Features {
		if !installed[key] {
			return fmt.Errorf("missing --%s, install the component before adding a service", key)
		}
	}
	return nil
}

func (s service) River() bool { return s.Has("jobs") || s.Has("outbox") }

func (s service) files(p *plan, templates map[string]string) error {
	for path, name := range templates {
		data, err := s.template(name)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := p.add(path, data, ""); err != nil {
			return err
		}
	}
	return nil
}

func (s service) scaffold(p *plan) error {
	dir := "services/" + s.Name + "/"
	if s.River() {
		if err := s.registry(p, s); err != nil {
			return err
		}
	}
	if s.Kind != "worker" {
		files := map[string]string{
			dir + "cmd/" + s.Name + "/main.go":         "main.go",
			dir + "etc/" + s.Name + ".yaml":            "service.yaml",
			dir + "internal/config/config.go":          "config.go",
			dir + "internal/svc/servicecontext.go":     "context.go",
			dir + "smoke/" + s.Name + "/smoke_test.go": s.Kind + "-smoke.go",
		}
		if s.Kind == "api" {
			files[dir+"internal/handler/operation_test.go"] = "api-operation_test.go"
		}
		if err := s.files(p, files); err != nil {
			return err
		}
	}
	if len(s.Features) > 0 {
		if err := s.database(p, s.Kind != "worker"); err != nil {
			return err
		}
	}
	switch {
	case s.Kind == "worker":
		return s.workers(p, s.Name)
	case s.River():
		return s.workers(p, s.Name+"-worker")
	}
	return nil
}

func (s service) addWorker(p *plan, name string, options []string, installed map[string]bool) error {
	if !profile.ValidCommand(name) || name == s.Name {
		return errors.New("expected a distinct worker command name")
	}
	if i := slices.Index(options, "--preview"); i >= 0 {
		p.preview = true
		options = slices.Delete(options, i, i+1)
	}
	worker := service{Module: s.Module, Service: profile.Service{Name: s.Name, Kind: "worker"}}
	if err := worker.configure(options, installed); err != nil {
		return err
	}
	dir := "services/" + s.Name + "/"
	if _, err := os.Lstat(dir + "cmd/" + name); err == nil {
		existing, err := s.LoadWorkerCase(name)
		if err != nil || existing.Once || !slices.Equal(existing.Features, worker.Features) ||
			len(worker.Features) == 0 && existing.Mode != "ticker" {
			return fmt.Errorf("%s: incompatible existing worker", name)
		}
		for _, f := range []string{"cmd/" + name + "/main.go", "etc/" + name + ".yaml", "smoke/" + name + "/smoke_test.go"} {
			info, err := os.Lstat(dir + f)
			if err != nil || !info.Mode().IsRegular() {
				return fmt.Errorf("%s: expected existing worker file", dir+f)
			}
		}
		if worker.River() {
			return s.registry(p, service{})
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if len(worker.Features) > 0 {
		if err := s.registry(p, worker); err != nil {
			return err
		}
		cfg, err := os.ReadFile(dir + "etc/" + s.Name + ".yaml")
		if err != nil {
			return err
		}
		var sections map[string]any
		if err := yaml.UnmarshalStrict(cfg, &sections); err != nil {
			return err
		}
		if err := worker.database(p, s.Kind != "worker" && sections["Postgres"] != nil); err != nil {
			return err
		}
	}
	return worker.workers(p, name)
}

func (s service) registry(p *plan, addition service) error {
	db, _, err := profile.LoadDatabase(s.Name)
	if err != nil {
		return err
	}
	if !db.River && !addition.River() && !s.River() {
		return nil
	}
	dir := "services/" + s.Name + "/"
	file := dir + "internal/jobregistry/registry.go"
	layout := service{Module: s.Module, Service: profile.Service{Name: s.Name}}
	include := func(feature string) error {
		if layout.Has(feature) {
			return fmt.Errorf("%s: duplicate %s worker, run replicas of one command", s.Name, feature)
		}
		layout.Features = append(layout.Features, feature)
		return nil
	}
	required := slices.Clone(s.Features)
	if db.River {
		commands, err := os.ReadDir(dir + "cmd")
		if err != nil {
			return err
		}
		for _, entry := range commands {
			if entry.Name() == s.Name && s.Kind != "worker" {
				continue
			}
			c, err := s.LoadWorkerCase(entry.Name())
			if err != nil {
				return err
			}
			if slices.Contains(c.Features, "inbox") {
				required = append(required, c.Features...)
				continue
			}
			for _, feature := range c.Features {
				if err := include(feature); err != nil {
					return err
				}
			}
		}
		if !layout.River() {
			return fmt.Errorf("%s: River requires a jobs or publication worker", s.Name)
		}
	}
	prior := layout
	for _, feature := range []string{"jobs", "outbox"} {
		if addition.Has(feature) {
			if err := include(feature); err != nil {
				return err
			}
		}
		if slices.Contains(required, feature) && !layout.Has(feature) {
			return fmt.Errorf("%s: missing %s worker", s.Name, feature)
		}
	}
	data, err := layout.template("registry.go")
	if err != nil {
		return err
	}
	if !db.River {
		return p.add(file, data, "")
	}
	if !addition.River() {
		return p.add(file, data, digest(data))
	}
	current, err := prior.template("registry.go")
	if err != nil {
		return err
	}
	return p.add(file, data, digest(current))
}

func previewWorker(changes []plannedWrite) error {
	if len(changes) == 0 {
		fmt.Println("Worker already installed")
		return nil
	}
	slices.SortFunc(changes, func(a, b plannedWrite) int { return strings.Compare(a.path, b.path) })
	for _, w := range changes {
		fmt.Println(w.path)
		switch filepath.Base(w.path) {
		case "case.json":
			var c profile.WorkerCase
			if err := json.Unmarshal(w.data, &c); err != nil {
				return err
			}
			fmt.Printf("  %s", w.data)
			if !slices.Contains(c.Features, "inbox") {
				if slices.Contains(c.Features, "jobs") {
					fmt.Println("  queue default")
				}
				if slices.Contains(c.Features, "outbox") {
					fmt.Println("  queue publish")
				}
			}
		case "postgres.json":
			fmt.Printf("  %s", w.data)
		}
	}
	return nil
}

func (s service) workers(p *plan, name string) error {
	if s.Has("inbox") {
		s.Command = name
		if err := s.worker(p); err != nil {
			return err
		}
		recovery := s
		recovery.Command = s.Name + "-reconcile"
		recovery.Features = []string{"inbox"}
		recovery.Reconcile = true
		if err := recovery.worker(p); err != nil {
			return err
		}
		if !s.River() {
			return nil
		}
		name = s.Name + "-worker"
	} else if s.Kind == "worker" {
		s.Command = name
		return s.worker(p)
	}
	if s.Has("jobs") {
		local := s
		local.Command = s.Name + "-jobs"
		local.Features = []string{"jobs"}
		if err := local.worker(p); err != nil {
			return err
		}
	}
	if s.Has("outbox") {
		s.Command = name
		s.Features = []string{"outbox"}
		return s.worker(p)
	}
	return nil
}

func (s service) worker(p *plan) error {
	dir := "services/" + s.Name + "/"
	name := s.Command
	smoke := profile.WorkerCase{Kind: "worker", Mode: "ticker"}
	kind := "worker"
	files := map[string]string{}
	if len(s.Features) > 0 {
		smoke.Mode, smoke.Role, smoke.Features, smoke.Once = "durable", "worker", s.Features, s.Reconcile
		kind = "durable"
		if s.Has("jobs") && !s.Has("inbox") {
			files[dir+"internal/tasks/task.go"] = "task.go"
			files[dir+"internal/tasks/task_test.go"] = "task_test.go"
			files["tests/compatibility/jobs/"+s.Name+"_task_v1.json"] = "task.json"
		}
	}
	files[dir+"cmd/"+name+"/main.go"] = kind + ".go"
	files[dir+"etc/"+name+".yaml"] = kind + ".yaml"
	files[dir+"smoke/"+name+"/smoke_test.go"] = kind + "-smoke.go"
	data, err := json.Marshal(smoke)
	if err != nil {
		return err
	}
	if err := p.add(s.WorkerCasePath(name), append(data, '\n'), ""); err != nil {
		return err
	}
	return s.files(p, files)
}

var migrationName = regexp.MustCompile("^([0-9]{5})_([a-z][a-z0-9_]*)[.]sql$")

func (s service) database(p *plan, app bool) error {
	dir := "services/" + s.Name + "/"
	prior, raw, err := profile.LoadDatabase(s.Name)
	if err != nil {
		return err
	}
	db := profile.Database{River: s.River() || prior.River}
	if app || slices.Contains(prior.Roles, "app") {
		db.Roles = append(db.Roles, "app")
	}
	if s.River() || s.Has("inbox") || slices.Contains(prior.Roles, "worker") {
		db.Roles = append(db.Roles, "worker")
	}
	if !slices.Equal(prior.Roles, db.Roles) || prior.River != db.River {
		data, err := json.Marshal(db)
		if err != nil {
			return err
		}
		old := ""
		if raw != nil {
			old = digest(raw)
		}
		if err := p.add(dir+"postgres.json", append(data, '\n'), old); err != nil {
			return err
		}
	}
	installed := map[string]bool{}
	files, err := filepath.Glob(dir + "migrations/*.sql")
	if err != nil {
		return err
	}
	version := 0
	for _, file := range files {
		parts := migrationName.FindStringSubmatch(filepath.Base(file))
		if parts == nil {
			return fmt.Errorf("%s: invalid migration filename", file)
		}
		num, err := strconv.Atoi(parts[1])
		if err != nil || num <= version {
			return fmt.Errorf("%s: invalid migration version", file)
		}
		version = num
		installed[parts[2]] = true
	}
	login := s.Name + "_worker"
	if app {
		login = s.Name + "_app"
	}
	for _, m := range []struct {
		enable     bool
		name, file string
	}{
		{s.Has("idempotency"), "idempotency", "internal/platform/idempotency/schema.sql"},
		{s.River() && !prior.River, "river", "dev/templates/river.sql"},
		{s.Has("inbox"), "inbox", "internal/platform/inbox/schema.sql"},
		{s.Has("inbox"), "redrive", "internal/platform/inbox/redrive/schema.sql"},
		{s.Has("inbox"), "reconcile", "internal/platform/inbox/reconcile/schema.sql"},
	} {
		if !m.enable {
			continue
		}
		version++
		if installed[m.name] || version > 99999 {
			return fmt.Errorf("%s: migration would conflict with existing history", m.name)
		}
		data, err := os.ReadFile(m.file)
		if err != nil {
			return err
		}
		sql := strings.NewReplacer("__OWNER__", s.Name, "__APP__", login).Replace(string(data))
		if err := p.add(fmt.Sprintf("%smigrations/%05d_%s.sql", dir, version, m.name), []byte(sql), ""); err != nil {
			return err
		}
	}
	return nil
}

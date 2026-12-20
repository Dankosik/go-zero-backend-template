package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"example.com/backend/dev/internal/profile"

	"golang.org/x/mod/modfile"
	"gopkg.in/yaml.v2"
)

type dataSources uint16

const (
	postgres dataSources = 1 << iota
	cache
	jetstream
	river
	nats
	pgx
	migration
	relay
	executor
	inbox
	outbox
	idempotency
)

var dataFeatures = []struct {
	source       dataSources
	section, dir string
}{
	{postgres, "Postgres", "internal/platform/postgres"},
	{cache, "Cache", "internal/platform/redis"},
	{jetstream, "JetStream", "internal/platform/jetstream"},
}

func installedData() (dataSources, error) {
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		return 0, err
	}
	assets, err := profile.Installed(modfile.ModulePath(mod))
	if err != nil {
		return 0, err
	}
	var selected dataSources
	for _, feature := range dataFeatures {
		if assets[strings.ToLower(feature.section)] {
			selected |= feature.source
		}
	}
	for key, flag := range messaging {
		if assets[key] {
			selected |= flag
		}
	}
	return selected, nil
}

var messaging = map[string]dataSources{"jobs": river, "outbox": outbox, "inbox": inbox, "idempotency": idempotency}

func (inv *inventory) checkData(files map[string]bool) error {
	migrations := make(map[string]bool)
	for file := range files {
		parts := strings.Split(file, "/")
		if len(parts) != 4 || parts[0] != "services" || parts[2] != "migrations" || !strings.HasSuffix(file, ".sql") {
			continue
		}
		if inv.installed&postgres == 0 {
			return fmt.Errorf("%s: migrations require Postgres selection", file)
		}
		migrations[parts[1]] = true
	}
	for i, t := range inv.Targets {
		configured, err := t.configuredData(inv.installed)
		if err != nil {
			return err
		}
		for _, key := range t.features {
			if inv.installed&messaging[key] == 0 {
				return fmt.Errorf("%s: missing --%s in the product export", t.ID, key)
			}
		}
		if t.Mode == "ticker" && configured&(postgres|jetstream) != 0 || t.Mode == "durable" && configured&postgres == 0 {
			return fmt.Errorf("%s: resources do not match %s worker mode", t.config(), t.Mode)
		}
		if configured&jetstream != 0 && t.Mode != "durable" {
			return fmt.Errorf("%s: JetStream requires a durable worker", t.config())
		}
		if configured&postgres != 0 {
			service, _, _ := strings.Cut(t.ID, "/")
			if !migrations[service] {
				return fmt.Errorf("%s: Postgres requires SQL in services/%s/migrations", t.config(), service)
			}
			db, data, err := profile.LoadDatabase(service)
			if err != nil {
				return err
			}
			if data == nil {
				db.Roles = []string{"app"}
			}
			if t.Role == "" {
				t.Role = "app"
			}
			if !slices.Contains(db.Roles, t.Role) || db.River && inv.installed&river == 0 {
				return fmt.Errorf("%s: database role or River selection disagrees with services/%s/postgres.json", t.ID, service)
			}
			t.river = db.River
		}
		t.Postgres = configured&postgres != 0
		t.Cache = configured&cache != 0
		t.JetStream = configured&jetstream != 0
		inv.Targets[i] = t
	}
	return nil
}

func (t target) configuredData(installed dataSources) (dataSources, error) {
	file := t.config()
	data, err := os.ReadFile(file)
	if err != nil {
		return 0, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var config map[string]any
	if err := dec.Decode(&config); err != nil || config == nil || dec.Decode(new(any)) != io.EOF {
		return 0, fmt.Errorf("%s: expected one YAML mapping with unique keys", file)
	}
	var configured dataSources
	for _, feature := range dataFeatures {
		for key, value := range config {
			if !strings.EqualFold(key, feature.section) {
				continue
			}
			section, ok := value.(map[any]any)
			if key != feature.section || !ok {
				return 0, fmt.Errorf("%s: expected a %s mapping", file, feature.section)
			}
			if installed&feature.source == 0 {
				return 0, fmt.Errorf("%s: %s requires --%s in the product export", file, feature.section, strings.ToLower(feature.section))
			}
			if feature.source == postgres {
				owner, _, _ := strings.Cut(t.ID, "/")
				role := "app"
				if t.Mode == "durable" {
					role = "worker"
				}
				if section["Database"] != owner || section["User"] != owner+"_"+role {
					return 0, fmt.Errorf("%s: expected the owner's database and %s login", file, role)
				}
			}
			configured |= feature.source
		}
	}
	return configured, nil
}

func (t target) checkDataImports(imported dataSources) error {
	for _, feature := range dataFeatures {
		selected := feature.source == postgres && t.Postgres || feature.source == cache && t.Cache || feature.source == jetstream && t.JetStream
		if selected != (imported&feature.source != 0) {
			return fmt.Errorf("%s: %s section must match %s imports of %s", t.config(), feature.section, t.ID, feature.dir)
		}
	}
	switch {
	case imported&migration != 0:
		return fmt.Errorf("%s: serving commands cannot import migration packages", t.ID)
	case imported&(nats|relay) != 0 && !t.JetStream:
		return fmt.Errorf("%s: broker imports require a JetStream worker", t.ID)
	case imported&executor != 0 && t.Mode != "durable":
		return fmt.Errorf("%s: only durable workers may import the job executor, use jobs/enqueue for inserts", t.ID)
	case imported&river != 0 && (!t.river || !t.Postgres):
		return fmt.Errorf("%s: River imports require an owner with jobs and River migrations", t.ID)
	case imported&river != 0 && slices.Contains(t.features, "inbox") && !slices.Contains(t.features, "jobs") && !slices.Contains(t.features, "outbox"):
		return fmt.Errorf("%s: plain Inbox must be independent of River", t.ID)
	case imported&(pgx|idempotency) != 0 && !t.Postgres:
		return fmt.Errorf("%s: database imports require Postgres", t.ID)
	case imported&inbox != 0 && t.Mode != "durable":
		return fmt.Errorf("%s: Inbox imports require a durable worker", t.ID)
	}
	for _, key := range t.features {
		if imported&messaging[key] == 0 {
			return fmt.Errorf("%s: missing %s imports", t.ID, key)
		}
	}
	return nil
}

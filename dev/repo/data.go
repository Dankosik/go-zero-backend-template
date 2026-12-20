package main

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"gopkg.in/yaml.v2"
)

type dataSources uint8

const (
	postgres dataSources = 1 << iota
	cache
)

var dataFeatures = []struct {
	source       dataSources
	section, dir string
	files        []string
}{
	{postgres, "Postgres", "internal/platform/postgres", []string{
		"dev/migrate/main.go", "dev/migrate/main_test.go", "dev/migrate/history.go", "dev/migrate/manifest.go",
		"dev/postgres.just", "dev/migrations.py", "deploy/postgres.sql",
		"internal/platform/postgres/pool.go", "internal/platform/postgres/pool_test.go",
	}},
	{cache, "Cache", "internal/platform/redis", []string{
		"internal/platform/redis/client.go", "internal/platform/redis/client_test.go", "deploy/valkey.conf",
	}},
}

func installedData(files map[string]bool) (dataSources, error) {
	policy, err := os.ReadFile("dev/policy/mode")
	if err != nil {
		return 0, err
	}
	mode := strings.TrimSpace(string(policy))
	var provenance map[string]string
	switch mode {
	case "template":
		if files[".foundation.json"] {
			return 0, errors.New("template policy conflicts with .foundation.json")
		}
	case "product":
		data, err := os.ReadFile(".foundation.json")
		if err != nil {
			return 0, err
		}
		if err := json.Unmarshal(data, &provenance); err != nil || provenance == nil {
			return 0, errors.New(".foundation.json: invalid product provenance")
		}
	default:
		return 0, errors.New("dev/policy/mode: expected template or product")
	}
	var selected dataSources
	for _, feature := range dataFeatures {
		key := strings.ToLower(feature.section)
		value, declared := provenance[key]
		if declared && value != "true" {
			return 0, fmt.Errorf(".foundation.json: %s must be \"true\" when selected", key)
		}
		enabled := mode == "template" || declared
		for _, file := range feature.files {
			if files[file] != enabled {
				return 0, fmt.Errorf("%s: file presence disagrees with %s selection", file, feature.section)
			}
		}
		if enabled {
			selected |= feature.source
		}
	}
	return selected, nil
}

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
		configured, err := configuredData(t.config(), inv.installed)
		if err != nil {
			return err
		}
		if configured&postgres != 0 {
			service, _, _ := strings.Cut(t.ID, "/")
			if !migrations[service] {
				return fmt.Errorf("%s: Postgres requires SQL in services/%s/migrations", t.config(), service)
			}
		}
		inv.Targets[i].Postgres = configured&postgres != 0
		inv.Targets[i].Cache = configured&cache != 0
	}
	return nil
}

func configuredData(file string, installed dataSources) (dataSources, error) {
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
			if _, ok := value.(map[any]any); key != feature.section || !ok {
				return 0, fmt.Errorf("%s: expected a %s mapping", file, feature.section)
			}
			if installed&feature.source == 0 {
				return 0, fmt.Errorf("%s: %s requires --%s in the product export", file, feature.section, strings.ToLower(feature.section))
			}
			configured |= feature.source
		}
	}
	return configured, nil
}

func (t target) checkDataImports(imported dataSources) error {
	for _, feature := range dataFeatures {
		selected := feature.source == postgres && t.Postgres || feature.source == cache && t.Cache
		if selected != (imported&feature.source != 0) {
			return fmt.Errorf("%s: %s section must match %s imports of %s", t.config(), feature.section, t.ID, feature.dir)
		}
	}
	return nil
}

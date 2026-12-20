package main

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"gopkg.in/yaml.v2"
)

const postgresPackage = "internal/platform/postgres"

func postgresInstalled(files map[string]bool) (bool, error) {
	mode, err := os.ReadFile("dev/policy/mode")
	if err != nil {
		return false, err
	}
	var selected bool
	switch strings.TrimSpace(string(mode)) {
	case "template":
		if files[".foundation.json"] {
			return false, errors.New("template policy conflicts with .foundation.json")
		}
		selected = true
	case "product":
		data, err := os.ReadFile(".foundation.json")
		if err != nil {
			return false, err
		}
		var provenance map[string]string
		if err := json.Unmarshal(data, &provenance); err != nil || provenance == nil {
			return false, errors.New(".foundation.json: invalid product provenance")
		}
		if value, ok := provenance["postgres"]; ok {
			if value != "true" {
				return false, errors.New(".foundation.json: postgres must be \"true\" when selected")
			}
			selected = true
		}
	default:
		return false, errors.New("dev/policy/mode: expected template or product")
	}
	for _, file := range []string{
		"dev/migrate/main.go", "dev/migrate/main_test.go", "dev/migrate/history.go", "dev/migrate/manifest.go",
		"dev/postgres.just", "dev/migrations.py", "deploy/postgres.sql",
		"internal/platform/postgres/pool.go", "internal/platform/postgres/pool_test.go",
	} {
		if files[file] != selected {
			return false, fmt.Errorf("%s: file presence disagrees with Postgres selection", file)
		}
	}
	return selected, nil
}

func (inv *inventory) checkData(files map[string]bool) error {
	selected := slices.Contains(inv.Tools, "dev/migrate")
	migrations := make(map[string]bool)
	for file := range files {
		parts := strings.Split(file, "/")
		if len(parts) != 4 || parts[0] != "services" || parts[2] != "migrations" || !strings.HasSuffix(file, ".sql") {
			continue
		}
		if !selected {
			return fmt.Errorf("%s: migrations require Postgres selection", file)
		}
		migrations[parts[1]] = true
	}
	for i, t := range inv.Targets {
		configured, err := postgresConfigured(t.config())
		if err != nil {
			return err
		}
		if configured {
			service, _, _ := strings.Cut(t.ID, "/")
			if !selected {
				return fmt.Errorf("%s: Postgres requires --postgres in the product export", t.config())
			}
			if !migrations[service] {
				return fmt.Errorf("%s: Postgres requires SQL in services/%s/migrations", t.config(), service)
			}
		}
		inv.Targets[i].Postgres = configured
	}
	return nil
}

func postgresConfigured(file string) (bool, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return false, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var config map[string]any
	if err := dec.Decode(&config); err != nil || config == nil || dec.Decode(new(any)) != io.EOF {
		return false, fmt.Errorf("%s: expected one YAML mapping with unique keys", file)
	}
	for key, value := range config {
		if strings.EqualFold(key, "Postgres") {
			if _, ok := value.(map[any]any); key != "Postgres" || !ok {
				return false, fmt.Errorf("%s: expected a Postgres mapping", file)
			}
		}
	}
	_, present := config["Postgres"]
	return present, nil
}

func (t target) checkPostgres(imported bool) error {
	if t.Postgres != imported {
		return fmt.Errorf("%s: Postgres section must match %s imports of %s", t.config(), t.ID, postgresPackage)
	}
	return nil
}

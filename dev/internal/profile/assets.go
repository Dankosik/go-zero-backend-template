package profile

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"

	"golang.org/x/mod/module"
)

const GeneratorVersion = "1"

func DataAssets(feature string) []string {
	switch feature {
	case "postgres":
		return []string{
			"dev/migrate/main.go", "dev/migrate/main_test.go", "dev/migrate/history.go", "dev/migrate/manifest.go",
			"dev/postgres.just", "dev/migrations.py", "deploy/postgres.sql",
			"internal/platform/postgres/pool.go", "internal/platform/postgres/pool_test.go",
		}
	case "cache":
		return []string{
			"internal/platform/redis/client.go", "internal/platform/redis/client_test.go", "deploy/valkey.conf",
		}
	default:
		return nil
	}
}

var sourceCommit = regexp.MustCompile("^[0-9a-f]{40}$")

func ParseProvenance(data []byte, modulePath string) (map[string]string, error) {
	var fields map[string]string
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return nil, errors.New(".foundation.json: invalid product provenance")
	}
	if module.CheckPath(modulePath) != nil || fields["module"] != modulePath {
		return nil, errors.New(".foundation.json: module must match go.mod")
	}
	if !sourceCommit.MatchString(fields["source_commit"]) {
		return nil, errors.New(".foundation.json: expected a full source_commit SHA")
	}
	if fields["generator_version"] != GeneratorVersion {
		return nil, fmt.Errorf(".foundation.json: expected generator_version %s", GeneratorVersion)
	}
	for key, value := range fields {
		switch key {
		case "module", "source_commit", "generator_version":
			continue
		}
		if DataAssets(key) == nil {
			return nil, fmt.Errorf(".foundation.json: unknown field %q", key)
		}
		if value != "true" {
			return nil, fmt.Errorf(".foundation.json: %s must be \"true\" when selected", key)
		}
	}
	return fields, nil
}

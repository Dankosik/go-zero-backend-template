package profile

import (
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/mod/module"
)

const GeneratorVersion = "1"

var Components = []string{"postgres", "cache", "idempotency", "jobs", "jetstream", "outbox", "inbox"}

func Resolve(keys []string) []string {
	all := slices.Clone(keys)
	for i := 0; i < len(all); i++ {
		switch all[i] {
		case "outbox":
			all = append(all, "jobs", "jetstream")
		case "inbox":
			all = append(all, "postgres", "jetstream")
		case "jobs", "idempotency":
			all = append(all, "postgres")
		}
	}
	slices.Sort(all)
	return slices.Compact(all)
}

func DataAssets(feature string) []string {
	switch feature {
	case "postgres":
		return []string{
			"dev/migrate/main.go", "dev/migrate/main_test.go", "dev/migrate/history.go", "dev/migrate/manifest.go",
			"dev/postgres.just", "dev/migrations.py", "deploy/postgres.sql",
			"internal/platform/postgres/pool.go", "internal/platform/postgres/pool_test.go",
			"internal/platform/postgres/transaction.go",
		}
	case "cache":
		return []string{
			"internal/platform/redis/client.go", "internal/platform/redis/client_test.go", "deploy/valkey.conf",
		}
	case "idempotency":
		return []string{"internal/platform/idempotency/key.go", "internal/platform/idempotency/key_test.go",
			"internal/platform/idempotency/schema.sql", "internal/platform/idempotency/README.md"}
	case "jobs":
		return []string{
			"dev/templates/task.go.tmpl", "dev/templates/task.json.tmpl", "dev/templates/task_test.go.tmpl",
			"dev/templates/registry.go.tmpl",
			"dev/templates/durable.go.tmpl", "dev/templates/durable.yaml.tmpl", "dev/templates/durable-smoke.go.tmpl",
			"dev/migrate/river.go", "dev/migrate/river_test.go", "dev/templates/river.sql",
			"internal/platform/jobs/enqueue/client.go",
			"internal/platform/jobs/client.go", "internal/platform/jobs/client_test.go", "internal/platform/jobs/README.md",
		}
	case "jetstream":
		return []string{
			"deploy/nats/README.md",
			"internal/platform/jetstream/client.go", "internal/platform/jetstream/client_test.go",
			"internal/platform/jetstream/delivery.go", "internal/platform/jetstream/README.md",
			"internal/platform/event/event.go", "internal/platform/event/header.go", "internal/platform/event/event_test.go",
			"internal/platform/event/trace.go", "internal/platform/event/trace_test.go", "internal/platform/event/README.md",
		}
	case "outbox":
		return []string{
			"internal/platform/outbox/publication.go", "internal/platform/outbox/relay/worker.go",
			"internal/platform/outbox/relay/worker_test.go",
			"internal/platform/outbox/repair/repair.go",
		}
	case "inbox":
		return []string{
			"dev/templates/durable.go.tmpl", "dev/templates/durable.yaml.tmpl", "dev/templates/durable-smoke.go.tmpl",
			"internal/platform/inbox/schema.sql", "internal/platform/inbox/inbox.go",
			"internal/platform/local/recovery/config.go",
			"internal/platform/inbox/process.go", "internal/platform/inbox/subscriber.go", "internal/platform/inbox/quarantine.go",
			"internal/platform/inbox/ready.go",
			"internal/platform/inbox/reconcile/coverage.go", "internal/platform/inbox/redrive/approval.go",
			"internal/platform/inbox/redrive/redrive_test.go",
			"internal/platform/inbox/reconcile/reconcile.go", "internal/platform/inbox/reconcile/schema.sql",
			"internal/platform/inbox/redrive/redrive.go", "internal/platform/inbox/redrive/schema.sql",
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
	var selected []string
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
		selected = append(selected, key)
	}
	for _, key := range Resolve(selected) {
		if fields[key] != "true" {
			return nil, fmt.Errorf(".foundation.json: missing required component %s", key)
		}
	}
	return fields, nil
}

func Installed(modulePath string) (map[string]bool, error) {
	policy, err := os.ReadFile("dev/policy/mode")
	if err != nil {
		return nil, err
	}
	mode := strings.TrimSpace(string(policy))
	var fields map[string]string
	switch mode {
	case "template":
		for _, file := range []string{".foundation.json", ".foundation-files.json"} {
			if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("template policy conflicts with %s", file)
			}
		}
	case "product":
		data, err := os.ReadFile(".foundation.json")
		if err != nil {
			return nil, err
		}
		fields, err = ParseProvenance(data, modulePath)
		if err != nil {
			return nil, err
		}
		var index struct {
			Version int    `json:"version"`
			Profile string `json:"profile"`
			Files   map[string]struct {
				Hash string `json:"sha256"`
			} `json:"files"`
		}
		raw, err := os.ReadFile(".foundation-files.json")
		if err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &index) != nil || index.Version != 1 || index.Profile != "product" ||
			index.Files[".foundation.json"].Hash != fmt.Sprintf("%x", sha256.Sum256(data)) {
			return nil, errors.New(".foundation-files.json: stale or invalid .foundation.json provenance")
		}
	default:
		return nil, errors.New("dev/policy/mode: expected template or product")
	}
	installed := make(map[string]bool)
	required := make(map[string]bool)
	for _, key := range Components {
		enabled := mode == "template" || fields[key] == "true"
		for _, file := range DataAssets(key) {
			required[file] = required[file] || enabled
		}
		installed[key] = enabled
	}
	for file, needed := range required {
		info, err := os.Lstat(file)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if (err == nil) != needed || err == nil && !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%s: file presence disagrees with component selection", file)
		}
	}
	return installed, nil
}

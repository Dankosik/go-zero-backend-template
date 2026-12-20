//go:build messaging

package adoption_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func (root exportedProduct) boundaries(t *testing.T) {
	before := root.snapshot(t)
	for _, tc := range []struct{ file, user, swapped string }{
		{"records", "records_app", "records_worker"},
		{"records-worker", "records_worker", "records_app"},
	} {
		path := "services/records/etc/" + tc.file + ".yaml"
		orig := before[path]
		if !strings.Contains(orig, "User: "+tc.user) {
			t.Fatalf("missing serving user in %s", path)
		}
		write := func(content string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(string(root), path), []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
		}
		write(strings.Replace(orig, "User: "+tc.user, "User: "+tc.swapped, 1))
		root.command(t, "owner's database", "just", "list-targets", "--json")
		write(orig)
	}
	for _, tc := range []struct{ dir, pkg, dependency, reason string }{
		{"records/internal/svc", "svc", "example.org/acme/internal/platform/jobs", "job executor"},
		{"records/cmd/receive", "main", "github.com/riverqueue/river", "plain Inbox"},
		{"solo/internal/svc", "svc", "github.com/jackc/pgx/v5", "database imports"},
		{"solo/internal/svc", "svc", "github.com/riverqueue/river", "River imports"},
	} {
		file := filepath.Join(string(root), "services", tc.dir, "accidental.go")
		body := fmt.Sprintf("package %s\nimport _ %q\n", tc.pkg, tc.dependency)
		if err := os.WriteFile(file, []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
		root.command(t, tc.reason, "just", "list-targets", "--json")
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
	plan := root.command(t, "", "just", "list-targets", "--json")
	file := filepath.Join(t.TempDir(), "plan.json")
	if err := os.WriteFile(file, []byte(plan), 0600); err != nil {
		t.Fatal(err)
	}
	prepare := func(args ...string) string {
		t.Helper()
		return root.command(t, "", append([]string{"go", "run", "./dev/repo", "contexts", filepath.Join(t.TempDir(), "batch"), "linux/amd64"}, args...)...)
	}
	prepare("--plan", file)
	t.Setenv("SMOKE_ACTION", "")
	if selected := prepare("records/records-worker"); selected != "records/records-worker" {
		t.Fatalf("single build included other commands: %s", selected)
	}
	t.Setenv("SMOKE_ACTION", "smoke")
	if selected := prepare("records/records-worker"); selected != "records/receive\nrecords/records\nrecords/records-jobs\nrecords/records-reconcile\nrecords/records-worker" {
		t.Fatalf("smoke requires exactly the owner's database commands: %s", selected)
	}
}

//go:build messaging

package adoption_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestEditedComponent(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	starter, product, plan := root+"/starter", root+"/product", root+"/plan"
	command := func(dir, wantError string, args ...string) string {
		t.Helper()
		return exportedProduct(dir).command(t, wantError, args...)
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		return command(dir, "", append([]string{"git"}, args...)...)
	}
	commit := func(dir string) string {
		t.Helper()
		git(dir, "add", "-A")
		git(dir, "-c", "user.name=Adopter", "-c", "user.email=adoption@example.org", "commit", "-qm", "Synthetic adoption fixture")
		return git(dir, "rev-parse", "HEAD")
	}
	read := func(path string) string {
		t.Helper()
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	edit := func(path, old, updated string) {
		t.Helper()
		data := read(path)
		if strings.Count(data, old) != 1 {
			t.Fatalf("missing edit in %s", path)
		}
		write(path, strings.Replace(data, old, updated, 1))
	}
	clean := func(dir, sha string) {
		t.Helper()
		if git(dir, "rev-parse", "HEAD") != sha || git(dir, "status", "--porcelain", "--untracked-files=all") != "" {
			t.Fatal("original product changed")
		}
	}
	component := func(wantError string, args ...string) string {
		t.Helper()
		return command(starter, wantError, append([]string{"python3", "-IB", "dev/component.py"}, args...)...)
	}
	git("../..", "clone", "-q", "--no-hardlinks", ".", starter)
	command(starter, "", "go", "run", "./dev/generator", "new-project", "example.org/adopt", product, "--postgres")
	for _, owner := range []string{"records", "solo"} {
		command(product, "", "go", "run", "./dev/generator", "add-service", owner, "api")
	}
	write(starter+"/justfile", "starter-check:\n    @echo upgraded\n\n"+read(starter+"/justfile"))
	approved := commit(starter)
	api := product + "/services/records"
	logic := api + "/internal/logic/doublelogic.go"
	edit(logic, "req.Value == nil", "req.Value == nil || *req.Value < -100")
	handler := api + "/internal/handler/doublehandler.go"
	edit(handler, "var req types.DoubleRequest", "w.Header().Set(\"Cache-Control\", \"no-store\")\n\t\tvar req types.DoubleRequest")
	edit(api+"/etc/records.yaml", "127.0.0.1:8080", "127.0.0.1:9098")
	write(product+"/justfile", read(product+"/justfile")+"\nteam-check:\n    @echo retained\n")
	test := api + "/internal/logic/adopted_test.go"
	write(test, `package logic

import (
	"testing"

	"example.org/adopt/services/records/internal/types"
	"github.com/stretchr/testify/require"
)

func TestAdoptedRule(t *testing.T) {
	value := int32(-101)
	_, err := new(DoubleLogic).Double(&types.DoubleRequest{Value: &value})
	require.Error(t, err)
}
`)
	command(product, "", "go", "mod", "edit", "-require=github.com/stretchr/testify@v1.12.1")
	command(product, "", "go", "mod", "tidy")
	sql := api + "/migrations/00007_records.sql"
	write(sql, "-- +goose Up\nCREATE TABLE app.record (id bigint PRIMARY KEY);\n")
	git(product, "init", "-q")
	base := commit(product)
	preview := func(dir, wantError string) {
		t.Helper()
		component(wantError, "preview", dir, "records", "outbox", approved, plan)
	}
	for _, kind := range []string{"conflict", "symlink", "provenance"} {
		dir := root + "/" + kind
		git(product, "clone", "-q", "--no-hardlinks", ".", dir)
		path := dir + "/services/records/cmd/records-worker"
		var want string
		switch kind {
		case "conflict":
			write(path+"/main.go", "package main\n")
			want = "conflicts with an existing product file"
		case "symlink":
			if err := os.Symlink(root, path); err != nil {
				t.Fatal(err)
			}
			want = "Unsafe symlink"
		case "provenance":
			write(dir+"/.foundation-files.json", "{}\n")
			want = "stale provenance"
		}
		sha := commit(dir)
		preview(dir, want)
		clean(dir, sha)
	}
	result := component("", "preview", product, "records", "outbox", approved, plan)
	lines := strings.Split(result, "\n")
	digest := lines[len(lines)-1]
	clean(product, base)
	stale := root + "/stale"
	git(product, "clone", "-q", "--no-hardlinks", ".", stale)
	write(stale+"/later", "edited\n")
	newer := commit(stale)
	component("Stale product revision", "apply", stale, plan, digest)
	clean(stale, newer)
	for _, file := range []string{plan + "/install.patch", plan + "/return.patch"} {
		patch := read(file)
		write(file, patch+"\n")
		component("Patch differs from review", "apply", product, plan, digest)
		clean(product, base)
		write(file, patch)
	}
	partial := root + "/partial"
	git(product, "clone", "-q", "--no-hardlinks", ".", partial)
	git(partial, "apply", "--index", "--exclude=.foundation*", plan+"/install.patch")
	if git(partial, "diff", "--cached", "--name-only") == "" {
		t.Fatal("expected a partial installation")
	}
	component("complete uncommitted install", "return", partial, plan, digest)
	recovered := root + "/recovered"
	git(root, "clone", "-q", "--no-hardlinks", plan+"/product", recovered)
	clean(recovered, base)
	product = recovered
	component("", "apply", product, plan, digest)
	component("", "return", product, plan, digest)
	clean(product, base)
	component("", "apply", product, plan, digest)
	installed := commit(product)
	for _, name := range []string{logic, handler, sql, test} {
		path := strings.TrimPrefix(name, root+"/product/")
		if git(product, "diff", "--name-only", base, installed, "--", path) != "" {
			t.Fatalf("lost edit in %s", name)
		}
	}
	for path, token := range map[string]string{
		"/go.mod": "github.com/stretchr/testify v1.12.1", "/.foundation.json": approved,
		"/services/records/etc/records.yaml":               "127.0.0.1:9098",
		"/services/records/smoke/records-worker/case.json": "durable",
		"/services/records/migrations/00008_river.sql":     "records_worker",
	} {
		if !strings.Contains(read(product+path), token) {
			t.Fatalf("missing %q in %s", token, path)
		}
	}
	if command(product, "", "just", "team-check") != "retained" || command(product, "", "just", "starter-check") != "upgraded" {
		t.Fatal("three-way recipe merge failed")
	}
	for range 2 {
		command(product, "", "go", "run", "./dev/generator", "generate")
		clean(product, installed)
	}
	component("", "preview", product, "records", "outbox", approved, root+"/repeat")
	if read(root+"/repeat/install.patch") != "" {
		t.Fatal("repeated install produced changes")
	}
	component("Stale product revision", "return", product, plan, digest)
	clean(product, installed)

	mixed := root + "/mixed"
	git(root, "clone", "-q", "--no-hardlinks", product, mixed)
	const relay = "/services/records/cmd/records-worker/main.go"
	edit(mixed+relay, "check destination, subject and binding", "verify the immutable binding")
	edited := commit(mixed)
	result = component("", "preview", mixed, "records", "jobs", approved, root+"/jobs")
	clean(mixed, edited)
	lines = strings.Split(result, "\n")
	component("", "apply", mixed, root+"/jobs", lines[len(lines)-1])
	if diff := git(mixed, "diff", "--cached", "--name-only", "--", strings.TrimPrefix(relay, "/"), "services/records/migrations"); diff != "" {
		t.Fatalf("jobs installation touched the edited relay or migration history: %s", diff)
	}
	mixedSHA := commit(mixed)
	if got := command(mixed, "", "go", "run", "./dev/repo", "list"); got != "records/records\nrecords/records-jobs\nrecords/records-worker\nsolo/solo" {
		t.Fatalf("unexpected mixed commands: %s", got)
	}
	for range 2 {
		command(mixed, "", "go", "run", "./dev/generator", "generate")
		clean(mixed, mixedSHA)
	}

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "records", "app")
	migrate := func(dir string) {
		t.Helper()
		cmd := cluster.Migration(t, product, "records")
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("migrate: %v\n%s", err, out)
		}
	}
	query := func(statement string) string {
		t.Helper()
		return probe.PSQL(t, cluster.Container, "records", statement)
	}
	migrate(root + "/product")
	query("INSERT INTO app.record VALUES (3)")
	query("CREATE ROLE records_worker LOGIN; GRANT USAGE ON SCHEMA app TO records_worker; ALTER ROLE records_worker IN DATABASE records SET search_path = app, pg_temp")
	migrate(product)
	if query("SELECT id FROM app.record") != "3" {
		t.Fatal("lost existing data")
	}
	git(product, "restore", "--source="+base, "--staged", "--worktree", "--",
		"services/records/cmd", "services/records/internal", "services/records/etc",
		"services/records/smoke", "services/records/service.profile")
	candidate := commit(product)
	report := root + "/retirement.json"
	check := func(wantError string) {
		t.Helper()
		jobs := query("SELECT count(*) FROM app.river_job WHERE state <> 'completed'")
		write(report, fmt.Sprintf(`{"owner":"records","deployed":%q,"candidate":%q,"writers_stopped":true,"replay_closed":true,"restore_closed":true,"jobs":%s,"deliveries":0,"quarantine":0}`, installed, candidate, jobs))
		component(wantError, "check-removal", product, "records", installed, report)
	}
	query("INSERT INTO app.river_job (kind, args, max_attempts) VALUES ('example', '{}', 3)")
	check("Unresolved jobs")
	query("UPDATE app.river_job SET state = 'completed', finalized_at = now()")
	check("")
	if command(product, "", "go", "run", "./dev/repo", "list") != "records/records\nsolo/solo" {
		t.Fatal("retired command still active")
	}
	git(product, "rm", "-q", "services/records/migrations/00008_river.sql")
	candidate = commit(product)
	check("migration history must remain intact")
}

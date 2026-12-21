package main_test

import (
	"bytes"
	"crypto/sha256"
	"debug/buildinfo"
	"debug/elf"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

const (
	module      = "module fixture.invalid/app\n\ngo 1.27\n"
	atlasConfig = "ListenOn: 127.0.0.1:8080\nPeers:\n  Ledger: {Target: '127.0.0.1:8081', TimeoutMillis: 400}\n"
	program     = "package main\n\nfunc main() {}\n"
	worker      = "package main\n\nimport \"fixture.invalid/app/internal/report\"\n\nfunc main() { report.Print(owner) }\n"
)

func write(t *testing.T, name, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(data), 0644); err != nil {
		t.Fatal(err)
	}
}

func newModule(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	write(t, "go.mod", module)
	write(t, "go.sum", "")
	write(t, "dev/migrate/tool.go", program)
	write(t, "dev/repo/tool.go", program)
}

func services(t *testing.T) {
	t.Helper()
	newModule(t)
	write(t, "dev/tools/go.mod", "module fixture.invalid/tools\n\ngo 1.27\n")
	write(t, "dev/tools/go.sum", "")
	write(t, "api/http/atlas.api", `syntax = "v1"`)
	write(t, "api/proto/ledger/v1/ledger.proto", `syntax = "proto3";`)
	write(t, "internal/gen/ledgerv1/client.go", "package ledgerv1\n")
	write(t, "services/atlas/cmd/atlas/peer.go", "package main\nimport _ \"fixture.invalid/app/internal/gen/ledgerv1\"\n")
	write(t, "services/atlas/etc/atlas.yaml", atlasConfig)
	write(t, "services/ledger/etc/ledger.yaml", "ListenOn: 127.0.0.1:8081\n")
	write(t, "internal/report/report.go", `package report

import (
	_ "embed"
	"fmt"
	"os"
)

//go:embed label.txt
var label string

func Print(owner string) { fmt.Print(label, owner, os.Args[1:]) }
`)
	write(t, "internal/report/label.txt", "owner=")
	for _, owner := range []string{"ledger", "atlas"} {
		root := "services/" + owner
		write(t, root+"/cmd/"+owner+"/entry.go", program)
		write(t, root+"/cmd/worker/entry.go", worker)
		write(t, root+"/cmd/worker/value.go", fmt.Sprintf("package main\n\nconst owner = %q\n", owner))
		write(t, root+"/etc/worker.yaml", "Profile: local\n")
		write(t, root+"/smoke/worker/case.json", `{"kind":"worker"}`)
	}
}

func output(t *testing.T, command string, args ...string) string {
	t.Helper()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), command, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", command, args, err, &stderr)
	}
	return string(out)
}

func reject(t *testing.T, cli, diagnostic string, args ...string) {
	t.Helper()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), cli, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err == nil || len(out) != 0 || !strings.Contains(stderr.String(), diagnostic) {
		t.Fatalf("repo %v: expected failure mentioning %q, got %v, stdout %q, stderr %q", args, diagnostic, err, out, &stderr)
	}
}

func TestRepositoryCLI(t *testing.T) {
	cli := filepath.Join(t.TempDir(), "repo")
	output(t, "go", "build", "-mod=readonly", "-o", cli, ".")
	t.Run("inventory", func(t *testing.T) {
		services(t)
		write(t, "services/planned/README.md", "Documentation")
		write(t, "services/examples/testdata/example.go", program)
		write(t, "services/testdata/example.go", program)
		write(t, "dev/testdata/demo/entry.go", program)
		write(t, "internal/report/testdata/fixture.txt", "fixture")
		write(t, "internal/report/fixture_test.go", "package report\n\nimport _ \"embed\"\n\n//go:embed testdata/fixture.txt\nvar fixture string\n")
		write(t, "services/atlas/cmd/index-job/task.go", program)
		write(t, "services/atlas/etc/index-job.yaml", "Profile: local\n")
		write(t, "services/atlas/smoke/index-job/case.json", `{"kind":"worker"}`)
		const ids = "atlas/atlas\natlas/index-job\natlas/worker\nledger/ledger\nledger/worker\n"
		if got := output(t, cli, "list"); got != ids {
			t.Errorf("list = %q, want %q", got, ids)
		}
		raw := output(t, cli, "list", "--json")
		if again := output(t, cli, "list", "--json"); again != raw {
			t.Errorf("non-deterministic inventory: %q then %q", raw, again)
		}
		got := jsontext.Value(raw)
		want := jsontext.Value(`{"schema":1,"tools":["dev/repo","dev/migrate"],"targets":[
			{"id":"atlas/atlas","package":"./services/atlas/cmd/atlas","kind":"api","peers":["ledger/ledger"]},
			{"id":"atlas/index-job","package":"./services/atlas/cmd/index-job","kind":"worker","peers":[],"mode":"ticker"},
			{"id":"atlas/worker","package":"./services/atlas/cmd/worker","kind":"worker","peers":[],"mode":"ticker"},
			{"id":"ledger/ledger","package":"./services/ledger/cmd/ledger","kind":"rpc","peers":[]},
			{"id":"ledger/worker","package":"./services/ledger/cmd/worker","kind":"worker","peers":[],"mode":"ticker"}
		]}`)
		if got.Canonicalize() != nil || want.Canonicalize() != nil || !bytes.Equal(got, want) {
			t.Errorf("list --json = %s, want %s", raw, want)
		}
	})
	t.Run("eventOwner", func(t *testing.T) {
		services(t)
		write(t, "api/events/atlas/events/v1/opened.proto", "syntax = \"proto3\"; package atlas.events.v1; message Opened {}")
		output(t, cli, "list")
		write(t, "api/events/absent/events/v1/closed.proto", "syntax = \"proto3\"; package absent.events.v1; message Closed {}")
		reject(t, cli, "services/absent/cmd", "list")
	})
	t.Run("namedPeers", func(t *testing.T) {
		services(t)
		write(t, "api/proto/catalog/v1/catalog.proto", "syntax = \"proto3\";")
		write(t, "internal/gen/catalogv1/client.go", "package catalogv1\n")
		write(t, "services/catalog/cmd/catalog/main.go", program)
		const provider = "services/catalog/etc/catalog.yaml"
		write(t, provider, "ListenOn: 127.0.0.1:8090\n")
		const caller = "services/atlas/etc/atlas.yaml"
		const config = atlasConfig + "  Catalog: {Target: '127.0.0.1:8090', TimeoutMillis: 350}\n"
		write(t, caller, config)
		reject(t, cli, "disagree with imported bindings", "list")
		write(t, "services/atlas/cmd/atlas/catalog.go", "package main\nimport _ \"fixture.invalid/app/internal/gen/catalogv1\"\n")
		plan := output(t, cli, "list", "--json")
		if !strings.Contains(plan, `"peers":["catalog/catalog","ledger/ledger"]`) {
			t.Fatalf("unexpected peers in %s", plan)
		}
		dest := filepath.Join(t.TempDir(), "batch")
		if got := output(t, cli, "contexts", dest, "linux/amd64", "atlas"); got != "atlas/atlas\ncatalog/catalog\nledger/ledger\n" {
			t.Fatalf("unexpected image selection %q", got)
		}
		write(t, caller, strings.NewReplacer("8081", "8090", "8090", "8081").Replace(config))
		reject(t, cli, "missing RPC peer", "list")
		write(t, caller, strings.Replace(config, "8080", "8090", 1))
		reject(t, cli, "caller listener", "list")
		write(t, caller, config+"listenon: 127.0.0.1:8090\n")
		reject(t, cli, "ambiguous", "list")
		write(t, caller, strings.ToLower(config))
		if got := output(t, cli, "list", "--json"); got != plan {
			t.Fatalf("case changed peer selection %s", got)
		}
		write(t, caller, config)
		write(t, provider, "ListenOn: 127.0.0.1:8081\n")
		reject(t, cli, "ambiguous RPC listener", "list")
	})
	t.Run("primaryWorkerCase", func(t *testing.T) {
		newModule(t)
		const file = "services/atlas/smoke/atlas/case.json"
		write(t, "services/atlas/cmd/atlas/entry.go", program)
		write(t, "services/atlas/etc/atlas.yaml", "IntervalMillis: 100\n")
		reject(t, cli, "worker smoke case", "list")
		write(t, file, `{"kind":"worker"}`)
		if got := output(t, cli, "list", "--json"); !strings.Contains(got, `"mode":"ticker"`) {
			t.Fatalf("missing ticker in %s", got)
		}
	})
	t.Run("transitiveCacheImport", func(t *testing.T) {
		services(t)
		write(t, "internal/platform/redis/client.go", "package redis\n")
		write(t, "internal/platform/redis/client_test.go", "package redis\n")
		write(t, "internal/view/view.go", "package view\nimport _ \"fixture.invalid/app/internal/platform/redis\"\n")
		write(t, "services/atlas/cmd/atlas/entry.go", "package main\nimport _ \"fixture.invalid/app/internal/view\"\nfunc main() {}\n")
		const config = "services/atlas/etc/atlas.yaml"
		write(t, config, atlasConfig+"Cache: {}\n")
		output(t, cli, "list", "--json")
		output(t, cli, "context", "atlas/atlas", filepath.Join(t.TempDir(), "image"))
		write(t, config, atlasConfig)
		reject(t, cli, "Cache section must match atlas/atlas imports", "list", "--json")
		write(t, config, atlasConfig+"Cache: {}\n")
		write(t, "services/atlas/etc/worker.yaml", "Cache: {}\n")
		reject(t, cli, "Cache section must match atlas/worker imports", "list", "--json")
	})
	t.Run("selection", func(t *testing.T) {
		services(t)
		reject(t, cli, "atlas/worker", "build", "worker")
		reject(t, cli, "ledger/worker", "run", "../worker")
		write(t, "services/atlas/cmd/atlas/default.pgo", "invalid local profile")
		output(t, cli, "build", "atlas")
		checkBinary(t, "out/bin/atlas/atlas/app", "services/atlas/cmd/atlas", runtime.GOOS, runtime.GOARCH)
		for _, path := range []string{"out/bin/atlas/worker", "out/bin/ledger"} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("unexpected build of %s: %v", path, err)
			}
		}
		write(t, "services/atlas/cmd/atlas/entry.go", "package main\n\nimport \"fixture.invalid/app/internal/report\"\n\nfunc main() { report.Print(\"primary\") }\n")
		if got := output(t, cli, "run", "atlas"); got != "owner=primary[-f services/atlas/etc/atlas.yaml]" {
			t.Errorf("run atlas = %q", got)
		}
		if got := output(t, cli, "run", "ledger/worker"); got != "owner=ledger[-f services/ledger/etc/worker.yaml]" {
			t.Errorf("run ledger/worker = %q", got)
		}
	})
	for _, platform := range []struct{ command, dir, os, arch string }{
		{"build", "out/bin", runtime.GOOS, runtime.GOARCH},
		{"linux", "out/linux", "linux", "amd64"},
	} {
		t.Run(platform.command, func(t *testing.T) {
			services(t)
			write(t, "dev/migrate/default.pgo", "invalid local profile")
			write(t, "services/dev/smoke/dev/case.json", `{"kind":"worker"}`)
			write(t, "services/dev/cmd/dev/entry.go", program)
			write(t, "services/dev/etc/dev.yaml", "Profile: local\n")
			for _, name := range []string{"migrate", "repo"} {
				write(t, "services/dev/cmd/"+name+"/entry.go", program)
				write(t, "services/dev/etc/"+name+".yaml", "Profile: local\n")
				write(t, "services/dev/smoke/"+name+"/case.json", `{"kind":"worker"}`)
			}
			output(t, cli, platform.command)
			for _, name := range []string{"migrate", "repo"} {
				checkBinary(t, platform.dir+"/_tools/dev/"+name+"/app", "dev/"+name, platform.os, platform.arch)
				checkBinary(t, platform.dir+"/dev/"+name+"/app", "services/dev/cmd/"+name, platform.os, platform.arch)
			}
			for _, owner := range []string{"atlas", "ledger"} {
				for _, command := range []string{owner, "worker"} {
					path := platform.dir + "/" + owner + "/" + command + "/app"
					checkBinary(t, path, "services/"+owner+"/cmd/"+command, platform.os, platform.arch)
					if platform.command == "build" && command == "worker" {
						if got := output(t, path); got != "owner="+owner+"[]" {
							t.Errorf("%s ran %q", path, got)
						}
					}
				}
			}
		})
	}
	t.Run("context", func(t *testing.T) {
		services(t)
		write(t, "services/atlas/cmd/worker/.env", "private")
		write(t, "internal/report/report_test.go", "package report_test\n")
		write(t, "internal/report/local.key", "private")
		write(t, "internal/report/size.h", "#define SIZE 0\n")
		write(t, "internal/report/marker_linux_amd64.go", "package report\nfunc marker()\nfunc init() { marker() }\n")
		write(t, "internal/report/marker_linux_amd64.s", "#include \"size.h\"\nTEXT ·marker(SB), 0, $SIZE-0\n\tRET\n")
		dest := filepath.Join(t.TempDir(), "build context")
		output(t, cli, "context", "atlas/worker", dest)
		reject(t, cli, dest, "context", "ledger/worker", dest)
		want := []string{"go.mod", "go.sum", "internal/report/label.txt", "internal/report/marker_linux_amd64.go",
			"internal/report/marker_linux_amd64.s", "internal/report/report.go", "internal/report/size.h",
			"services/atlas/cmd/worker/entry.go", "services/atlas/cmd/worker/value.go"}
		checkContext(t, dest, want)
		batch := filepath.Join(t.TempDir(), "build contexts")
		if got := output(t, cli, "contexts", batch, "linux/amd64", "atlas/worker"); got != "atlas/worker\n" {
			t.Fatalf("worker selection = %q", got)
		}
		reject(t, cli, batch, "contexts", batch, "linux/amd64", "ledger/worker")
		checkContext(t, filepath.Join(batch, "atlas/worker"), want)
		t.Chdir(dest)
		t.Setenv("GOPROXY", "off")
		if got := output(t, "go", "run", "-mod=readonly", "./services/atlas/cmd/worker"); got != "owner=atlas[]" {
			t.Errorf("context program = %q", got)
		}
		t.Setenv("CGO_ENABLED", "0")
		t.Setenv("GOOS", "linux")
		t.Setenv("GOARCH", "amd64")
		out := filepath.Join(t.TempDir(), "app")
		output(t, "go", "build", "-mod=readonly", "-pgo=off", "-o", out, "./services/atlas/cmd/worker")
		checkBinary(t, out, "services/atlas/cmd/worker", "linux", "amd64")
	})
	t.Run("embeddedPrivateAsset", func(t *testing.T) {
		services(t)
		write(t, "internal/report/client.p12", "private")
		write(t, "internal/report/asset.go", "package report\nimport _ \"embed\"\n//go:embed client.p12\nvar secret []byte\n")
		reject(t, cli, "client.p12", "context", "atlas/worker", filepath.Join(t.TempDir(), "context"))
		rejectBatch(t, cli, "atlas/worker: internal/report/client.p12")
	})
	t.Run("foreignPackage", func(t *testing.T) {
		services(t)
		write(t, "services/ledger/public/report.go", "package public\n")
		write(t, "services/atlas/cmd/atlas/import.go", "package main\nimport _ \"fixture.invalid/app/services/ledger/public\"\n")
		rejectBatch(t, cli, "services/ledger/public: package outside", "atlas")
	})
	t.Run("linuxUnimportedPackage", func(t *testing.T) {
		services(t)
		write(t, "internal/unused/check_linux_amd64.go", "//go:build !cgo\n\npackage unused\nvar _ = missingOnLinux\n")
		output(t, cli, "list")
		reject(t, cli, "undefined: missingOnLinux", "linux")
	})
	t.Run("targetArchitecture", func(t *testing.T) {
		services(t)
		const cmd = "services/atlas/cmd/atlas"
		write(t, cmd+"/feature_linux_amd64.go", "package main\n")
		write(t, cmd+"/feature_linux_arm64.go", "package main\n")
		for _, arch := range []string{"amd64", "arm64"} {
			dest := filepath.Join(t.TempDir(), "context")
			output(t, cli, "context", "atlas/atlas", dest, "linux/"+arch)
			batch := filepath.Join(t.TempDir(), "batch")
			output(t, cli, "contexts", batch, "linux/"+arch, "atlas")
			want := []string{"go.mod", "go.sum", "internal/gen/ledgerv1/client.go", cmd + "/entry.go", cmd + "/feature_linux_" + arch + ".go", cmd + "/peer.go"}
			checkContext(t, dest, want)
			checkContext(t, filepath.Join(batch, "atlas/atlas"), want)
		}
	})
	t.Run("linkFailure", func(t *testing.T) {
		services(t)
		write(t, "services/ledger/cmd/ledger/entry.go", "package main\n")
		reject(t, cli, "ledger", "build")
		reject(t, cli, "ledger", "build", "ledger")
	})
	t.Run("commandDependencies", func(t *testing.T) { testCommandDependencies(t, cli) })
	testImagePlans(t, cli)
	t.Run("inspect", func(t *testing.T) { testInspect(t, cli) })
	testInvalidInventory(t, cli)
}

func testCommandDependencies(t *testing.T, cli string) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	newModule(t)
	for _, name := range []string{"go.mod", "go.sum"} {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		write(t, name, string(data))
	}
	if err := os.CopyFS("internal/platform", os.DirFS(filepath.Join(root, "internal/platform"))); err != nil {
		t.Fatal(err)
	}
	const (
		app     = "services/audit/cmd/audit/entry.go"
		worker  = "services/audit/cmd/reconcile/entry.go"
		config  = "services/audit/etc/reconcile.yaml"
		pg      = "Postgres: {Database: audit, User: audit_worker}\nJetStream: {}\n"
		command = `package main
import (
	"fmt"
	"os"

	_ "example.com/backend/internal/platform/inbox/reconcile"
	_ "example.com/backend/internal/platform/jetstream"
	_ "example.com/backend/internal/platform/postgres"
)
func main() {
	data, err := os.ReadFile(os.Args[2])
	if err != nil { panic(err) }
	fmt.Print(string(data))
}
`
	)
	write(t, "api/http/audit.api", `syntax = "v1"`)
	write(t, app, "package main\nimport _ \"example.com/backend/internal/platform/postgres\"\nfunc main() {}\n")
	write(t, "services/audit/etc/audit.yaml", "ListenOn: 127.0.0.1:8080\nPostgres: {Database: audit, User: audit_app}\n")
	write(t, "services/audit/migrations/00001_create.sql", "-- +goose Up\nSELECT 1;\n")
	write(t, worker, command)
	write(t, config, pg)
	write(t, "services/audit/smoke/reconcile/case.json", `{"kind":"worker","mode":"durable","role":"worker","once":true}`)
	reject(t, cli, "database role disagrees", "list")
	write(t, "services/audit/postgres.json", `{"roles":["app","worker"],"river":true}`)
	write(t, config, strings.Replace(pg, "audit_worker", "audit_app", 1))
	reject(t, cli, "worker login", "list")
	write(t, config, pg)
	plan := output(t, cli, "list", "--json")
	if !strings.Contains(plan, `"id":"audit/reconcile","package":"./services/audit/cmd/reconcile","kind":"worker","peers":[],"postgres":true,"mode":"durable","role":"worker","once":true,"jetstream":true`) {
		t.Fatalf("missing one-shot worker in %s", plan)
	}
	if got := output(t, cli, "run", "audit/reconcile"); got != pg {
		t.Fatalf("wrong one-shot configuration: %q", got)
	}
	for _, tc := range []struct{ action, expected string }{
		{"", "audit/reconcile\n"},
		{"smoke", "audit/audit\naudit/reconcile\n"},
	} {
		t.Setenv("SMOKE_ACTION", tc.action)
		if got := output(t, cli, "contexts", filepath.Join(t.TempDir(), "batch"), "linux/amd64", "audit/reconcile"); got != tc.expected {
			t.Errorf("image selection for %q = %q", tc.action, got)
		}
	}
	write(t, "services/solo/cmd/solo/entry.go", program)
	write(t, "services/solo/etc/solo.yaml", "ListenOn: 127.0.0.1:8082\n")
	for _, tc := range []struct{ dir, dependency, reason string }{
		{"audit/cmd/audit", "example.com/backend/internal/platform/jobs", "job executor"},
		{"audit/cmd/reconcile", "example.com/backend/internal/platform/jobs", "long-running workers"},
		{"audit/cmd/reconcile", "example.com/backend/internal/platform/outbox/relay", "long-running workers"},
		{"audit/cmd/reconcile", "github.com/riverqueue/river", "plain Inbox"},
		{"solo/cmd/solo", "github.com/jackc/pgx/v5", "database imports"},
		{"solo/cmd/solo", "github.com/riverqueue/river", "River imports"},
	} {
		file := "services/" + tc.dir + "/accidental.go"
		write(t, file, fmt.Sprintf("package main\nimport _ %q\n", tc.dependency))
		reject(t, cli, tc.reason, "list", "--json")
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
}

func checkContext(t *testing.T, dest string, want []string) {
	t.Helper()
	var files []string
	err := fs.WalkDir(os.DirFS(dest), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		files = append(files, path)
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(filepath.Join(dest, path))
		if err == nil && !bytes.Equal(data, source) {
			t.Errorf("%s: bytes differ from %s", dest, path)
		}
		return err
	})
	if err != nil || !slices.Equal(files, want) {
		t.Fatalf("%s files = %v, %v, want %v", dest, files, err, want)
	}
}

func rejectBatch(t *testing.T, cli, diagnostic string, args ...string) {
	t.Helper()
	dest := filepath.Join(t.TempDir(), "batch")
	reject(t, cli, diagnostic, append([]string{"contexts", dest, "linux/amd64"}, args...)...)
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected batch left output at %s: %v", dest, err)
	}
}

func testImagePlans(t *testing.T, cli string) {
	const app = `{"id":"atlas/atlas","package":"./services/atlas/cmd/atlas","kind":"api","peers":["ledger/ledger"]}`
	const peer = `{"id":"ledger/ledger","package":"./services/ledger/cmd/ledger","kind":"rpc","peers":[]}`
	plan := func(targets ...string) string {
		return `{"schema":1,"tools":["dev/repo","dev/migrate"],"targets":[` + strings.Join(targets, ",") + "]}"
	}
	t.Run("imageSelection", func(t *testing.T) {
		services(t)
		write(t, "full.json", output(t, cli, "list", "--json"))
		write(t, "group.json", plan(app, peer))
		const all = "atlas/atlas\natlas/worker\nledger/ledger\nledger/worker\n"
		const group = "atlas/atlas\nledger/ledger\n"
		for _, tc := range []struct{ args, want string }{
			{"", all}, {"--plan full.json", all}, {"--focus group.json", group},
			{"atlas", group}, {"atlas/atlas", group}, {"ledger/worker", "ledger/worker\n"},
		} {
			dest := filepath.Join(t.TempDir(), "batch")
			args := append([]string{"contexts", dest, "linux/amd64"}, strings.Fields(tc.args)...)
			if got := output(t, cli, args...); got != tc.want {
				t.Fatalf("contexts %q = %q, want %q", tc.args, got, tc.want)
			}
			if tc.want == group {
				data, err := os.ReadFile(filepath.Join(dest, "plan.json"))
				if err != nil || string(data) != plan(app, peer) {
					t.Fatalf("group plan = %s, %v", data, err)
				}
			}
			dirs, err := filepath.Glob(filepath.Join(dest, "*", "*"))
			if err != nil || len(dirs) != len(strings.Fields(tc.want)) {
				t.Fatalf("contexts %q created %v: %v", tc.args, dirs, err)
			}
			for _, id := range strings.Fields(tc.want) {
				owner, command, _ := strings.Cut(id, "/")
				dir := "services/" + owner + "/cmd/" + command
				files := []string{"go.mod", "go.sum"}
				if command == "worker" {
					files = append(files, "internal/report/label.txt", "internal/report/report.go", dir+"/entry.go", dir+"/value.go")
				} else if owner == "atlas" {
					files = append(files, "internal/gen/ledgerv1/client.go", dir+"/entry.go", dir+"/peer.go")
				} else {
					files = append(files, dir+"/entry.go")
				}
				checkContext(t, filepath.Join(dest, id), files)
			}
		}
		rejectBatch(t, cli, "unknown target", "worker")
		rejectBatch(t, cli, "differs from current inventory", "--plan", "group.json")
	})
	t.Run("stalePlan", func(t *testing.T) {
		services(t)
		write(t, "full.json", output(t, cli, "list", "--json"))
		write(t, "group.json", plan(app, peer))
		write(t, "services/atlas/etc/atlas.yaml", "ListenOn: 127.0.0.1:8080\n")
		if err := os.Remove("services/atlas/cmd/atlas/peer.go"); err != nil {
			t.Fatal(err)
		}
		rejectBatch(t, cli, "differs from current inventory", "--plan", "full.json")
		rejectBatch(t, cli, "differs from current inventory", "--focus", "group.json")
	})
	for _, tc := range []struct{ name, data, diagnostic string }{
		{"missingPeer", plan(app), "missing peer"},
		{"duplicateID", plan(app, peer, peer), "duplicate image target"},
		{"wrongOrder", plan(peer, app), "differs from current inventory"},
		{"unknownID", plan(peer, strings.ReplaceAll(peer, "ledger", "absent")), "differs from current inventory"},
		{"unknownSchema", strings.Replace(plan(peer), `"schema":1`, `"schema":2`, 1), "differs from current inventory"},
		{"staleTools", strings.Replace(plan(peer), "dev/repo", "dev/absent", 1), "differs from current inventory"},
		{"emptyFocus", plan(), "differs from current inventory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			services(t)
			write(t, "plan.json", tc.data)
			rejectBatch(t, cli, tc.diagnostic, "--focus", "plan.json")
		})
	}
}

func testInspect(t *testing.T, cli string) {
	newModule(t)
	const pkg = "services/atlas/cmd/worker"
	write(t, pkg+"/entry.go", program)
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOOS", "linux")
	t.Setenv("GOARCH", "amd64")
	t.Setenv("GOAMD64", "v1")
	t.Setenv("CGO_ENABLED", "0")
	output(t, "go", "build", "-mod=readonly", "-trimpath", "-o", "image/app", "./"+pkg)
	app, err := os.ReadFile("image/app")
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"inspect", "fixture.invalid/app", "atlas/worker", "image"}
	t.Run("caBundle", func(t *testing.T) {
		t.Chdir(t.TempDir())
		write(t, "image/app", string(app))
		reject(t, cli, "ca.crt", args...)
		write(t, "image/ca.crt", "")
		reject(t, cli, "nonempty regular file for ca.crt", args...)
		if err := os.Remove("image/ca.crt"); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("app", "image/ca.crt"); err != nil {
			t.Fatal(err)
		}
		reject(t, cli, "nonempty regular file for ca.crt", args...)
	})
	write(t, "image/ca.crt", "bundle")
	t.Run("metadata", func(t *testing.T) {
		version := output(t, "go", "version", "-m", "-json", "image/app")
		want := jsontext.Value(fmt.Sprintf(`{"BuildInfo":%s,"SHA256":"%x"}`, version, sha256.Sum256(app)))
		got := jsontext.Value(output(t, cli, args...))
		if got.Canonicalize() != nil || want.Canonicalize() != nil || !bytes.Equal(got, want) {
			t.Errorf("inspect = %s, want %s", got, want)
		}
		write(t, "out/linux/atlas/worker/app", "stale")
		again := jsontext.Value(output(t, cli, args...))
		if again.Canonicalize() != nil || !bytes.Equal(again, want) {
			t.Errorf("inspect with stale direct build = %s, want %s", again, want)
		}
	})
	t.Run("identity", func(t *testing.T) {
		reject(t, cli, "unexpected Go module", "inspect", "fixture.invalid/app/", "atlas/worker", "image")
		reject(t, cli, "unexpected Go module", "inspect", "fixture.invalid/app", "ledger/worker", "image")
		reject(t, cli, "invalid image target", "inspect", "fixture.invalid/app", "atlas/./worker", "image")
	})
	rejectApp := func(t *testing.T, data []byte, diagnostic string) {
		t.Helper()
		if err := os.WriteFile("image/app", data, 0755); err != nil {
			t.Fatal(err)
		}
		reject(t, cli, diagnostic, args...)
	}
	for _, tc := range []struct{ name, from, to, diagnostic string }{
		{"toolchain", runtime.Version(), strings.Repeat("x", len(runtime.Version())), "expected Go toolchain"},
		{"os", "GOOS=linux", "GOOS=plan9", "expected a linux/amd64"},
		{"arch", "GOARCH=amd64", "GOARCH=arm64", "expected a linux/amd64"},
		{"cpu", "GOAMD64=v1", "GOAMD64=v2", `expected CGO_ENABLED=0 and GOAMD64=v1, got CGO_ENABLED="0" and GOAMD64="v2"`},
		{"cgo", "CGO_ENABLED=0", "CGO_ENABLED=1", `expected CGO_ENABLED=0 and GOAMD64=v1, got CGO_ENABLED="1" and GOAMD64="v1"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.ReplaceAll(app, []byte(tc.from), []byte(tc.to))
			rejectApp(t, data, tc.diagnostic)
		})
	}
	var header elf.Header64
	if _, err := binary.Decode(app, binary.LittleEndian, &header); err != nil {
		t.Fatal(err)
	}
	t.Run("truncated", func(t *testing.T) {
		rejectApp(t, app[:header.Ehsize], "unrecognized file format")
	})
	for _, tc := range []struct {
		name    string
		machine elf.Machine
		kind    elf.Type
	}{
		{"machine", elf.EM_AARCH64, elf.ET_EXEC},
		{"type", elf.EM_X86_64, elf.ET_DYN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(app)
			h := header
			h.Machine, h.Type = uint16(tc.machine), uint16(tc.kind)
			if _, err := binary.Encode(data, binary.LittleEndian, h); err != nil {
				t.Fatal(err)
			}
			rejectApp(t, data, "expected EM_X86_64 ET_EXEC")
		})
	}
	for _, segment := range []elf.ProgType{elf.PT_INTERP, elf.PT_DYNAMIC} {
		t.Run(segment.String(), func(t *testing.T) {
			data := bytes.Clone(app)
			for i := range header.Phnum {
				entry := data[header.Phoff+uint64(i)*uint64(header.Phentsize):]
				if binary.LittleEndian.Uint32(entry) == uint32(elf.PT_NOTE) {
					binary.LittleEndian.PutUint32(entry, uint32(segment))
					rejectApp(t, data, "unexpected ELF segment "+segment.String())
					return
				}
			}
			t.Fatal("Go executable has no PT_NOTE to replace")
		})
	}
}

func checkBinary(t *testing.T, file, pkg, goos, arch string) {
	t.Helper()
	info, err := buildinfo.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	settings := make(map[string]string)
	for _, setting := range info.Settings {
		settings[setting.Key] = setting.Value
	}
	if info.Path != "fixture.invalid/app/"+pkg || settings["GOOS"] != goos || settings["GOARCH"] != arch ||
		strings.HasPrefix(file, "out/linux/") && settings["CGO_ENABLED"] != "0" {
		t.Errorf("%s: unexpected build info %s", file, info)
	}
}

func testInvalidInventory(t *testing.T, cli string) {
	t.Run("testdataDependency", func(t *testing.T) {
		services(t)
		const dir = "internal/testdata/report"
		write(t, dir+"/report.go", "package report\n")
		write(t, "services/atlas/cmd/atlas/entry.go", "package main\n\nimport _ \"fixture.invalid/app/"+dir+"\"\n\nfunc main() {}\n")
		dest := filepath.Join(t.TempDir(), "context")
		reject(t, cli, dir, "context", "atlas/atlas", dest)
		if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rejected context left output at %s: %v", dest, err)
		}
		reject(t, cli, dir, "list", "--json")
	})
	t.Run("testdataEmbed", func(t *testing.T) {
		services(t)
		write(t, "internal/report/testdata/fixture.txt", "fixture")
		write(t, "internal/report/fixture.go", "package report\n\nimport _ \"embed\"\n\n//go:embed testdata/fixture.txt\nvar fixture string\n")
		reject(t, cli, "internal/report/testdata/fixture.txt", "list", "--json")
	})
	for _, file := range []string{"services/atlas/etc/atlas.yaml", "services/atlas/smoke/worker/case.json"} {
		t.Run("wrongCase/"+filepath.Base(file), func(t *testing.T) {
			services(t)
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(file); err != nil {
				t.Fatal(err)
			}
			write(t, filepath.Join(filepath.Dir(file), strings.ToUpper(filepath.Base(file))), string(data))
			reject(t, cli, file, "list", "--json")
		})
	}
	t.Run("removedTrackedFile", func(t *testing.T) {
		services(t)
		const file = "services/atlas/cmd/worker/value.go"
		for _, args := range [][]string{{"init", "-q"}, {"add", file}} {
			cmd := exec.CommandContext(t.Context(), "git", args...)
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
			if data, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v\n%s", args, err, data)
			}
		}
		output(t, cli, "list")
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
		reject(t, cli, file, "list", "--json")
	})
	t.Run("workerUnavailableOnLinux", func(t *testing.T) {
		services(t)
		write(t, "services/atlas/cmd/quiet/entry.go", "//go:build !linux || !amd64 || cgo\n\n"+program)
		write(t, "services/atlas/etc/quiet.yaml", "Profile: local\n")
		write(t, "services/atlas/smoke/quiet/case.json", `{"kind":"worker"}`)
		reject(t, cli, "services/atlas/cmd/quiet", "list", "--json")
	})
	t.Run("empty", func(t *testing.T) {
		newModule(t)
		reject(t, cli, "no deployable commands", "list", "--json")
	})
	t.Run("symlink", func(t *testing.T) {
		services(t)
		if err := os.Symlink(t.TempDir(), "services/atlas/cmd/alias"); err != nil {
			t.Fatal(err)
		}
		reject(t, cli, "services/atlas/cmd/alias", "list", "--json")
	})
	const hidden = "//go:build auditprobe\n\n" + program
	for _, tc := range []struct{ name, file, contents, diagnostic string }{
		{"commandWithoutConfig", "services/other/cmd/other/README.md", "Command", "services/other/etc/other.yaml"},
		{"commandInTestdata", "services/testdata/cmd/job/main.go", program, "invalid service name"},
		{"smokeWithoutCommand", "services/other/smoke/other/case.json", `{"kind":"worker"}`, "services/other/cmd"},
		{"sourceWithoutCommand", "services/other/internal/logic.go", "package internal\n", "services/other/cmd"},
		{"apiWithoutCommand", "api/http/other.api", `syntax = "v1"`, "services/other/cmd"},
		{"protoWithoutCommand", "api/proto/other/v1/other.proto", `syntax = "proto3";`, "services/other/cmd"},
		{"missingConfig", "services/atlas/etc/worker.yaml", "", "services/atlas/etc/worker.yaml"},
		{"duplicateSection", "services/atlas/etc/atlas.yaml", "Cache: {}\nCache: {}\n", "expected one YAML mapping with unique keys"},
		{"missingSQL", "services/atlas/etc/atlas.yaml", atlasConfig + "Postgres: {Database: atlas, User: atlas_app}\n", "Postgres requires SQL"},
		{"missingCase", "services/atlas/smoke/worker/case.json", "", "smoke/worker/case.json"},
		{"swappedWorker", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"durable","role":"app"}`, "worker role"},
		{"durableWithoutPostgres", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"durable","role":"worker"}`, "durable worker mode"},
		{"tickerWithResources", "services/atlas/smoke/worker/case.json", `{"kind":"worker","role":"worker"}`, "ticker workers"},
		{"tickerOnce", "services/atlas/smoke/worker/case.json", `{"kind":"worker","once":true}`, "ticker workers"},
		{"invalidWorkerMode", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"unknown"}`, "expected ticker or durable mode"},
		{"invalidWorkerFeature", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"durable","role":"worker","features":["idempotency"]}`, "invalid worker feature"},
		{"unknownWorkerField", "services/atlas/smoke/worker/case.json", `{"kind":"worker","extra":true}`, "unknown"},
		{"missingTool", "dev/migrate/tool.go", "", "dev/migrate"},
		{"unknownKind", "services/atlas/smoke/worker/case.json", `{"kind":"unknown"}`, "smoke/worker/case.json"},
		{"orphanSmoke", "services/atlas/smoke/missing/case.json", `{"kind":"worker"}`, "smoke/missing"},
		{"orphanPeer", "services/ledger/etc/ledger.yaml", "ListenOn: 127.0.0.1:8888\n", "missing RPC peer"},
		{"singularPeer", "services/atlas/etc/atlas.yaml", atlasConfig + "Peer: {}\n", "use Peers"},
		{"duplicatePeers", "services/atlas/etc/atlas.yaml", atlasConfig + "peers: {Ledger: {Target: '127.0.0.1:8081', TimeoutMillis: 400}}\n", "ambiguous Peers"},
		{"duplicateName", "services/atlas/etc/atlas.yaml", atlasConfig + "  ledger: {Target: '127.0.0.1:8081', TimeoutMillis: 400}\n", "ambiguous Peers name"},
		{"unknownPeer", "services/atlas/etc/atlas.yaml", atlasConfig + "  Absent: {Target: '127.0.0.1:8081', TimeoutMillis: 400}\n", "missing RPC peer"},
		{"duplicateTarget", "services/atlas/etc/atlas.yaml", strings.Replace(atlasConfig, "Target:", "target: other, Target:", 1), "each exactly once"},
		{"duplicateTimeout", "services/atlas/etc/atlas.yaml", strings.Replace(atlasConfig, "TimeoutMillis:", "timeoutmillis: 250, TimeoutMillis:", 1), "each exactly once"},
		{"extraField", "services/atlas/etc/atlas.yaml", strings.Replace(atlasConfig, "Target:", "Unknown: true, Target:", 1), "each exactly once"},
		{"unusedPeer", "services/atlas/cmd/atlas/peer.go", "", "disagree with imported bindings"},
		{"undeclaredPeer", "services/atlas/etc/atlas.yaml", "ListenOn: 127.0.0.1:8080\n", "disagree with imported bindings"},
		{"wrongApplicationRole", "services/atlas/etc/atlas.yaml", atlasConfig + "Postgres: {Database: atlas, User: atlas_worker}\n", "app login"},
		{"ambiguousKind", "services/atlas/smoke/atlas/case.json", `{"kind":"worker"}`, "conflicting"},
		{"hiddenTag", "services/ledger/cmd/ledger/entry.go", hidden, "services/ledger/cmd/ledger"},
		{"unregisteredMain", "dev/extra/entry.go", hidden, "dev/extra/entry.go"},
		{"nestedCommand", "services/atlas/cmd/worker/nested/entry.go", "package nested\n", "cmd/worker/nested"},
		{"notMain", "services/atlas/cmd/atlas/entry.go", "package atlas\n", "services/atlas/cmd/atlas"},
		{"nestedModule", "services/atlas/go.mod", "module fixture.invalid/nested\n", "services/atlas/go.mod"},
		{"nestedToolModule", "dev/tools/other/go.mod", module, "dev/tools/other/go.mod: nested Go module"},
		{"testdataModule", "dev/testdata/demo/go.mod", module, "dev/testdata/demo/go.mod: nested Go module"},
		{"toolSource", "dev/tools/other/library.go", "package other\n", "dev/tools/other/library.go: the tools module must contain declarations only"},
		{"ignore", "go.mod", module + "\nignore ./services/atlas\n", "go.mod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			services(t)
			if tc.contents == "" {
				if err := os.Remove(tc.file); err != nil {
					t.Fatal(err)
				}
			} else {
				write(t, tc.file, tc.contents)
			}
			reject(t, cli, tc.diagnostic, "list", "--json")
		})
	}
}

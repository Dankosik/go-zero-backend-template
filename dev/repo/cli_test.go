package main_test

import (
	"bytes"
	"crypto/sha256"
	"debug/buildinfo"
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
	module  = "module fixture.invalid/app\n\ngo 1.27\n"
	program = "package main\n\nfunc main() {}\n"
	worker  = "package main\n\nimport \"fixture.invalid/app/internal/report\"\n\nfunc main() { report.Print(owner) }\n"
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

func provenance(t *testing.T, data string) {
	t.Helper()
	write(t, ".foundation.json", data)
	write(t, ".foundation-files.json", fmt.Sprintf(`{"version":1,"profile":"product","files":{".foundation.json":{"sha256":"%x"}}}`, sha256.Sum256([]byte(data))))
}

func newModule(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	write(t, "go.mod", module)
	write(t, "go.sum", "")
	write(t, "dev/policy/mode", "product\n")
	provenance(t, `{"module":"fixture.invalid/app","generator_version":"1","source_commit":"0123456789012345678901234567890123456789"}`)
	write(t, "dev/generator/tool.go", program)
	write(t, "dev/repo/tool.go", program)
}

func services(t *testing.T) {
	t.Helper()
	newModule(t)
	write(t, "services/atlas/service.profile", `{"name":"atlas","kind":"api","rpcClient":"ledger"}`)
	write(t, "services/ledger/service.profile", `{"name":"ledger","kind":"rpc"}`)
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
		write(t, root+"/etc/"+owner+".yaml", "Profile: local\n")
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
		want := jsontext.Value(`{"schema":1,"tools":["dev/generator","dev/repo"],"targets":[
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
		reject(t, cli, "services/absent/service.profile", "list")
	})
	t.Run("transitiveCacheImport", func(t *testing.T) {
		services(t)
		provenance(t, `{"module":"fixture.invalid/app","generator_version":"1","source_commit":"0123456789012345678901234567890123456789","cache":"true"}`)
		write(t, "deploy/valkey.conf", "")
		write(t, "internal/platform/redis/client.go", "package redis\n")
		write(t, "internal/platform/redis/client_test.go", "package redis\n")
		write(t, "internal/view/view.go", "package view\nimport _ \"fixture.invalid/app/internal/platform/redis\"\n")
		write(t, "services/atlas/cmd/atlas/entry.go", "package main\nimport _ \"fixture.invalid/app/internal/view\"\nfunc main() {}\n")
		const config = "services/atlas/etc/atlas.yaml"
		write(t, config, "Cache: {}\n")
		output(t, cli, "list", "--json")
		output(t, cli, "context", "atlas/atlas", filepath.Join(t.TempDir(), "image"))
		write(t, config, "Profile: local\n")
		reject(t, cli, "Cache section must match atlas/atlas imports", "list", "--json")
		write(t, config, "Cache: {}\n")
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
			write(t, "dev/generator/default.pgo", "invalid local profile")
			write(t, "services/dev/service.profile", `{"name":"dev","kind":"worker"}`)
			write(t, "services/dev/cmd/dev/entry.go", program)
			write(t, "services/dev/etc/dev.yaml", "Profile: local\n")
			for _, name := range []string{"generator", "repo"} {
				write(t, "services/dev/cmd/"+name+"/entry.go", program)
				write(t, "services/dev/etc/"+name+".yaml", "Profile: local\n")
				write(t, "services/dev/smoke/"+name+"/case.json", `{"kind":"worker"}`)
			}
			output(t, cli, platform.command)
			for _, name := range []string{"generator", "repo"} {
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
		dest := filepath.Join(t.TempDir(), "build context")
		output(t, cli, "context", "atlas/worker", dest)
		reject(t, cli, dest, "context", "ledger/worker", dest)
		var files []string
		err := fs.WalkDir(os.DirFS(dest), ".", func(path string, entry fs.DirEntry, err error) error {
			if err == nil && !entry.IsDir() {
				files = append(files, path)
			}
			return err
		})
		want := []string{"go.mod", "go.sum", "internal/report/label.txt", "internal/report/report.go",
			"services/atlas/cmd/worker/entry.go", "services/atlas/cmd/worker/value.go"}
		if err != nil || !slices.Equal(files, want) {
			t.Fatalf("context files = %v, %v, want %v", files, err, want)
		}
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
	})
	t.Run("targetArchitecture", func(t *testing.T) {
		services(t)
		const cmd = "services/atlas/cmd/atlas"
		write(t, cmd+"/feature_linux_amd64.go", "package main\n")
		write(t, cmd+"/feature_linux_arm64.go", "package main\n")
		for _, arch := range []string{"amd64", "arm64"} {
			dest := filepath.Join(t.TempDir(), "context")
			output(t, cli, "context", "atlas/atlas", dest, "linux/"+arch)
			files, err := filepath.Glob(filepath.Join(dest, cmd, "feature*.go"))
			if err != nil || len(files) != 1 || filepath.Base(files[0]) != "feature_linux_"+arch+".go" {
				t.Fatalf("linux/%s context: %v, %v", arch, files, err)
			}
		}
	})
	t.Run("linkFailure", func(t *testing.T) {
		services(t)
		write(t, "services/ledger/cmd/ledger/entry.go", "package main\n")
		reject(t, cli, "ledger", "build")
		reject(t, cli, "ledger", "build", "ledger")
	})
	testInvalidInventory(t, cli)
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
	for _, file := range []string{"services/atlas/service.profile", "services/atlas/smoke/worker/case.json"} {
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
		reject(t, cli, "add-service", "list", "--json")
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
		{"missingProfile", "services/atlas/service.profile", "", "services/atlas/service.profile"},
		{"missingConfig", "services/atlas/etc/worker.yaml", "", "services/atlas/etc/worker.yaml"},
		{"missingCase", "services/atlas/smoke/worker/case.json", "", "smoke/worker/case.json"},
		{"staleProvenance", ".foundation.json", `{"module":"fixture.invalid/app","generator_version":"1","source_commit":"1123456789012345678901234567890123456789"}`, "stale"},
		{"swappedWorker", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"durable","role":"app"}`, "worker role"},
		{"durableWithoutPostgres", "services/atlas/smoke/worker/case.json", `{"kind":"worker","mode":"durable","role":"worker"}`, "durable worker mode"},
		{"tickerWithResources", "services/atlas/smoke/worker/case.json", `{"kind":"worker","role":"worker"}`, "ticker workers"},
		{"undeclaredFeature", "services/atlas/service.profile", `{"name":"atlas","kind":"api","features":["outbox"]}`, "missing --outbox"},
		{"wrongCaseProfileOnly", "services/other/Service.profile", `{"name":"other","kind":"worker"}`, "services/other/service.profile"},
		{"missingTool", "dev/generator/tool.go", "", "dev/generator"},
		{"unknownKind", "services/atlas/smoke/worker/case.json", `{"kind":"unknown"}`, "smoke/worker/case.json"},
		{"orphanSmoke", "services/atlas/smoke/missing/case.json", `{"kind":"worker"}`, "smoke/missing"},
		{"orphanPeer", "services/atlas/service.profile", `{"name":"atlas","kind":"api","rpcClient":"lost"}`, "lost"},
		{"profileMismatch", "services/ledger/service.profile", `{"name":"wrong","kind":"rpc"}`, "services/ledger/service.profile"},
		{"hiddenTag", "services/atlas/cmd/atlas/entry.go", hidden, "services/atlas/cmd/atlas"},
		{"unregisteredMain", "dev/extra/entry.go", hidden, "dev/extra/entry.go"},
		{"nestedCommand", "services/atlas/cmd/worker/nested/entry.go", "package nested\n", "cmd/worker/nested"},
		{"notMain", "services/atlas/cmd/atlas/entry.go", "package atlas\n", "services/atlas/cmd/atlas"},
		{"nestedModule", "services/atlas/go.mod", "module fixture.invalid/nested\n", "services/atlas/go.mod"},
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

//go:build messaging

package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMessagingSmokeImages(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	run := func(dir, name string, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), name, args...)
		cmd.Dir = dir
		cmd.Stderr = os.Stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", name, args[0], err, out)
		}
		return out
	}
	t.Setenv("GOWORK", "off")
	root, err := filepath.Abs("../..")
	check(err)
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	check(err)
	const fixture = "tests/adoption/testdata/messaging"
	for _, path := range []string{"internal", "dev/internal", "dev/migrate", "deploy", fixture} {
		check(os.CopyFS(filepath.Join(tmp, path), os.DirFS(filepath.Join(root, path))))
	}
	copyFile := func(src, dst string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(root, src))
		check(err)
		dest := filepath.Join(tmp, dst)
		check(os.MkdirAll(filepath.Dir(dest), 0755))
		check(os.WriteFile(dest, data, 0644))
	}
	for _, path := range []string{"go.mod", "go.sum", "dev/smoke.sh", "dev/tools.sh"} {
		copyFile(path, path)
	}
	for _, owner := range []string{"orders", "audit"} {
		path := "services/" + owner
		copyFile(fixture+"/"+path+"/postgres.json", path+"/postgres.json")
		check(os.CopyFS(filepath.Join(tmp, path, "migrations"), os.DirFS(filepath.Join(root, fixture, path, "migrations"))))
	}
	for _, pair := range [][2]string{
		{"nats.conf", "nats.conf"}, {"publication.conf", "publication.conf"},
		{"orders.json", "streams/orders.json"}, {"advisories.json", "streams/advisories.json"},
		{"audit.json", "consumers/ORDERS/audit.json"},
	} {
		copyFile("deploy/nats/testdata/"+pair[0], "deploy/nats/smoke/"+pair[1])
	}
	arch := strings.TrimSpace(string(run(root, "docker", "version", "--format", "{{.Server.Arch}}")))
	bin := t.TempDir()
	build := []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + arch, "go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-pgo=off", "-o", bin}
	ids := []string{"catalog/catalog", "orders/orders", "orders/orders-worker", "audit/audit", "audit/audit-reconcile"}
	var targets []map[string]any
	for _, id := range ids {
		owner, command, _ := strings.Cut(id, "/")
		path := "services/" + owner + "/etc/" + command + ".yaml"
		copyFile(fixture+"/"+path, path)
		pkg := "./" + fixture + "/services/" + owner + "/cmd/" + command
		build = append(build, pkg)
		target := map[string]any{"id": id, "package": pkg, "peers": []string{}, "postgres": owner != "catalog", "jobs": owner == "orders"}
		switch id {
		case "catalog/catalog":
			target["kind"] = "rpc"
		case "orders/orders":
			target["kind"], target["role"], target["peers"] = "api", "app", []string{"catalog/catalog"}
		default:
			smoke := "services/" + owner + "/smoke/" + command
			data, err := os.ReadFile(filepath.Join(tmp, fixture, smoke, "case.json"))
			check(err)
			check(json.Unmarshal(data, &target))
			target["jetstream"] = true
			if id != "audit/audit-reconcile" {
				copyFile(fixture+"/"+smoke+"/observer", smoke+"/observer")
			}
		}
		targets = append(targets, target)
	}
	run(tmp, "env", build...)
	runtime := strings.TrimSpace(string(run(root, "awk", `$1=="FROM" && NF==2 {print $2}`, "build/Dockerfile")))
	if !strings.Contains(runtime, "@sha256:") {
		t.Fatal("expected pinned runtime image")
	}
	output := filepath.Join(tmp, "out/local")
	write := func(name string, value any) {
		t.Helper()
		data, err := json.Marshal(value)
		check(err)
		path := filepath.Join(output, name)
		check(os.MkdirAll(filepath.Dir(path), 0755))
		check(os.WriteFile(path, data, 0644))
	}
	prefix := "local-" + strings.ToLower(rand.Text()) + "/"
	refs := map[string]string{}
	for _, id := range ids {
		_, command, _ := strings.Cut(id, "/")
		tag := prefix + id + ":local"
		run(tmp, "docker", "buildx", "build", "--load", "--provenance=false", "--build-context", "runtime=docker-image://"+runtime,
			"--build-arg", "COMMAND="+command, "--file", fixture+"/Dockerfile", "--tag", tag, bin)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := exec.CommandContext(ctx, "docker", "image", "rm", tag).Run(); err != nil {
				t.Errorf("remove %s: %v", tag, err)
			}
		})
		refs[id] = strings.TrimSpace(string(run(tmp, "docker", "image", "inspect", "--format", "{{.Id}}", tag)))
		write("images/"+id+"/image.json", map[string]any{"id": id, "repository": prefix + id, "image_id": refs[id], "platform": "linux/" + arch, "local": true})
	}
	write("plan.json", map[string]any{"targets": targets})
	write("refs.json", refs)
	t.Logf("%s", run(tmp, "bash", "dev/smoke.sh", "runtime", output))
	run(root, "python3", "-IB", "-c", `
from pathlib import Path
import runpy
import sys

evidence = runpy.run_path("dev/evidence.py")
read, verify = evidence["read"], evidence["verify_smoke"]
local = Path(sys.argv[1])
targets = {row["id"]: row for row in read(local / "plan.json")["targets"]}
refs = read(local / "refs.json")
smokes = {key: read(local / "images" / key / "runtime.json") for key in targets}
for key, target in targets.items():
    record = smokes[key]
    if record["id"] != key or record["ref"] != refs[key]:
        raise ValueError("wrong runtime image")
    verify(target, targets, smokes)
    if target.get("mode") == "durable":
        for invalid in [dict(role="app"), dict(checks=[]),
                        dict(checks=["ticks" if check == "durable-effect" else check for check in record["checks"]])]:
            try:
                verify(target, targets, smokes | {key: record | invalid})
            except ValueError:
                continue
            raise ValueError("incomplete durable smoke evidence was accepted")
`, output)
}

//go:build messaging

package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"example.com/backend/tests/adoption"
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
	const module = "example.org/images"
	product := filepath.Join(tmp, "product")
	run(root, "go", "run", "./dev/generator", "new-project", module, product, "--outbox", "--inbox", "--idempotency")
	run(product, "go", "run", "./dev/generator", "add-service", "solo", "api")
	adoption.InstallMessaging(t, product, module)
	for _, omit := range []string{"projection", "orders/cmd/orders-repair", "audit/cmd/audit-redrive"} {
		check(os.RemoveAll(filepath.Join(product, "services", omit)))
	}
	for _, pair := range [][2]string{
		{"nats.conf", "nats.conf"}, {"publication.conf", "publication.conf"},
		{"orders.json", "streams/orders.json"}, {"advisories.json", "streams/advisories.json"},
		{"audit.json", "consumers/ORDERS/audit.json"},
	} {
		data, err := os.ReadFile(filepath.Join(root, "deploy/nats/testdata", pair[0]))
		check(err)
		dest := filepath.Join(product, "deploy/nats/smoke", pair[1])
		check(os.MkdirAll(filepath.Dir(dest), 0755))
		check(os.WriteFile(dest, data, 0644))
	}
	run(product, "go", "mod", "tidy")
	plan := run(product, "go", "run", "./dev/repo", "list", "--json")
	var inventory struct {
		Targets []struct {
			ID string `json:"id"`
		} `json:"targets"`
	}
	check(json.Unmarshal(plan, &inventory))
	var ids []string
	for _, target := range inventory.Targets {
		ids = append(ids, target.ID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{"audit/audit", "audit/audit-reconcile", "catalog/catalog", "orders/orders", "orders/orders-worker", "solo/solo"}) {
		t.Fatalf("missing or unexpected image target %v", ids)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		prefix := "local-" + fmt.Sprintf("%x", sha256.Sum256([]byte(product+"\n")))[:16]
		for _, id := range ids {
			tag := prefix + "/" + id + ":local"
			if exec.CommandContext(ctx, "docker", "image", "inspect", tag).Run() == nil {
				if err := exec.CommandContext(ctx, "docker", "image", "rm", tag).Run(); err != nil {
					t.Errorf("remove %s: %v", tag, err)
				}
			}
		}
	})
	run(product, "bash", "dev/images.sh", "image")
	output := filepath.Join(product, "out/local")
	check(os.WriteFile(filepath.Join(output, "plan.json"), plan, 0644))
	t.Logf("%s", run(product, "bash", "dev/smoke.sh", "runtime", output))
	run(product, "python3", "-IB", "-c", `
from pathlib import Path
import runpy

evidence = runpy.run_path("dev/evidence.py")
read, verify = evidence["read"], evidence["verify_smoke"]
local = Path("out/local")
targets = {row["id"]: row for row in read(local / "plan.json")["targets"]}
refs = read(local / "refs.json")
for key, target in targets.items():
    record = read(local / "images" / key / "runtime.json")
    if record["id"] != key or record["ref"] != refs[key]:
        raise ValueError("wrong runtime image")
    verify(target, targets, record)
    if target.get("mode") == "durable":
        for invalid in [dict(role="app"), dict(checks=[]),
                        dict(checks=["ticks" if check == "durable-effect" else check for check in record["checks"]])]:
            try:
                verify(target, targets, record | invalid)
            except ValueError:
                continue
            raise ValueError("incomplete durable smoke evidence was accepted")
`)
}

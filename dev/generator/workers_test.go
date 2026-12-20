package main

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/dev/internal/profile"
)

func TestRepeatAddWorker(t *testing.T) {
	t.Chdir(t.TempDir())
	owner := service{Service: profile.Service{Name: "records", Kind: "api"}}
	installed := map[string]bool{"inbox": true}
	const dir = "services/records/"
	const file = dir + "smoke/receive/case.json"
	for _, name := range []string{"cmd/receive/main.go", "etc/receive.yaml", "smoke/receive/smoke_test.go"} {
		if err := os.MkdirAll(filepath.Dir(dir+name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dir+name, []byte("edited"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const conflict = "receive: incompatible existing worker"
	repeat := func(want string, options ...string) {
		t.Helper()
		var p plan
		var got string
		if err := owner.addWorker(&p, "receive", options, installed); err != nil {
			got = err.Error()
		}
		if got != want || len(p.writes) > 0 {
			t.Fatalf("add-worker %v: got %q and %d pending writes, want %q and no writes", options, got, len(p.writes), want)
		}
	}
	writeCase := func(data string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	repeat(conflict)
	writeCase(`{"kind":"worker"}`)
	repeat("")
	repeat(conflict, "--inbox")
	writeCase(`{"kind":"worker","mode":"ticker","once":true}`)
	repeat(conflict)
	writeCase(`{"kind":"worker","mode":"durable","role":"worker"}`)
	repeat(conflict)
	writeCase(`{"kind":"worker","mode":"durable","role":"worker","features":["inbox"],"once":true}`)
	repeat(conflict, "--inbox")
	writeCase(`{"kind":"worker","mode":"durable","role":"worker","features":["inbox"]}`)
	repeat(conflict)
	repeat("", "--inbox")
	if err := os.Rename(file, file+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("case.json.saved", file); err != nil {
		t.Fatal(err)
	}
	repeat(conflict, "--inbox")
}

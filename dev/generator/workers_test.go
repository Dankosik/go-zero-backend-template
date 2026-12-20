package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/dev/internal/profile"
)

func TestWorkerQueueOwnership(t *testing.T) {
	t.Chdir(t.TempDir())
	owner := service{Service: profile.Service{Name: "records", Kind: "api"}}
	installed := map[string]bool{"jobs": true, "outbox": true, "inbox": true}
	const dir = "services/records/"
	if err := os.MkdirAll(dir+"cmd/local", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir+"smoke/local", 0o755); err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string]string{
		"postgres.json":         `{"roles":["worker"],"river":true}`,
		"smoke/local/case.json": `{"kind":"worker","mode":"durable","role":"worker","features":["jobs"]}`,
	} {
		if err := os.WriteFile(dir+path, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ flags, conflict string }{
		{"--jobs --outbox", "separate commands"},
		{"--jobs", "duplicate jobs worker"},
		{"--inbox --jobs", "duplicate jobs worker"},
	} {
		for _, mode := range []string{"", "--preview"} {
			var p plan
			err := owner.addWorker(&p, "more", strings.Fields(tc.flags+" "+mode), installed)
			if err == nil || !strings.Contains(err.Error(), tc.conflict) || len(p.writes) > 0 {
				t.Fatalf("%s %s: %v, %d writes", mode, tc.flags, err, len(p.writes))
			}
		}
	}
}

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

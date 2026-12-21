package profile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOneShotWorkerCase(t *testing.T) {
	t.Chdir(t.TempDir())
	const owner = "audit"
	const command = "audit-reconcile"
	file := WorkerCasePath(owner, command)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		options string
		valid   bool
	}{
		{"", true},
		{`,"features":["inbox"]`, true},
		{`,"features":["jobs"]`, false},
		{`,"features":["outbox"]`, false},
	} {
		data := `{"kind":"worker","mode":"durable","role":"worker","once":true` + tc.options + "}"
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := LoadWorkerCase(owner, command)
		if (err == nil) != tc.valid || err == nil && !got.Once {
			t.Errorf("load %s: got %+v, %v", data, got, err)
		}
	}
}

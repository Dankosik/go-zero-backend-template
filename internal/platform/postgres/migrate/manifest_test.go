package migrate

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMigrationRoles(t *testing.T) {
	for _, roles := range [][]string{nil, {"migrator"}, {"worker", "app"}, {"app", "app"}, {"app", "worker", "admin"}} {
		if _, err := (Options{Roles: roles}).Plan(); !errors.Is(err, ErrBundle) {
			t.Errorf("accepted migration roles %q", roles)
		}
	}
}

func TestLocalVerification(t *testing.T) {
	dir := t.TempDir()
	o := Options{Dir: filepath.Join(dir, "migrations"), VerifyFile: filepath.Join(dir, "verify.sql")}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("missing verification accepted")
	}
	const query = "SELECT true;"
	if err := os.WriteFile(o.VerifyFile, []byte(query), 0600); err != nil {
		t.Fatal(err)
	}
	if release, check, err := o.admit(Profile{}, nil); err != nil || release != "local" || check != query {
		t.Fatalf("local verification lost: %q, %q, %v", release, check, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("release accepted in local mode")
	}
}

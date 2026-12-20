package main

import (
	"os"
	"strings"
	"testing"
)

func TestVerifyToolsUsesRootGoDirective(t *testing.T) {
	tools, err := os.ReadFile("../tools/go.mod")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	t.Setenv("GOTOOLCHAIN", "invalid")
	t.Setenv("GOEXPERIMENT", "invalid")
	if err := os.WriteFile("go.mod", []byte("module unit.test/app\n\ngo 1.21.1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll("dev/tools", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(toolManifest, tools, 0600); err != nil {
		t.Fatal(err)
	}
	if err := runServices([]string{"verify-tools", "--api"}, ""); err == nil || !strings.Contains(err.Error(), "go version go1.21.1 ") {
		t.Errorf("expected root Go version check, got %v", err)
	}
	if err := runServices([]string{"verify-tools", "goctl"}, ""); err == nil || !strings.Contains(err.Error(), toolManifest) || !strings.Contains(err.Error(), "1.21.1") {
		t.Errorf("expected tools module version mismatch, got %v", err)
	}
}

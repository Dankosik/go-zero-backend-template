//go:build integration

package adoption_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func regenerateOpenAPI(t *testing.T, root, serviceDir string) {
	t.Helper()
	output := filepath.Join(serviceDir, "internal", "api", "api.gen.go")
	generate := func() []byte {
		t.Helper()
		check(t, os.RemoveAll(output))
		run(t, filepath.Join(serviceDir, "api"), oapiCodegenBin(root), "-config", "oapi-codegen.yaml", "openapi.yaml")
		return read(t, output)
	}
	if !bytes.Equal(generate(), generate()) {
		t.Fatalf("OpenAPI regeneration changed %s", output)
	}
}

func regenerateProto(t *testing.T, serviceDir, input, output string) {
	t.Helper()
	dir := filepath.Join(serviceDir, output)
	check(t, os.RemoveAll(dir))
	run(t, serviceDir, "buf", "generate", input)
	first := filepath.Join(t.TempDir(), "first")
	check(t, os.Rename(dir, first))
	run(t, serviceDir, "buf", "generate", input)
	run(t, serviceDir, "diff", "-ru", first, dir)
}

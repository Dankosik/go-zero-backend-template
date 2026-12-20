package logic

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRestoredProxyCanSupplyGoZero(t *testing.T) {
	first, _, _ := strings.Cut(os.Getenv("GOPROXY"), ",")
	if !strings.HasPrefix(first, "file:///") {
		t.Fatal("the first module source must be a local file proxy")
	}
	fresh := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-modcacherw", "-f", "{{.Module.Dir}}", "github.com/zeromicro/go-zero/core/conf")
	cmd.Env = append(cmd.Environ(), "GOPROXY="+first, "GOMODCACHE="+fresh)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("local proxy only, empty module cache: %v", err)
	}
	dir := strings.TrimSpace(string(out))
	if !strings.HasPrefix(dir, fresh+string(os.PathSeparator)) {
		t.Fatal("go-zero was not loaded into the empty module cache")
	}
	if _, err := os.Stat(filepath.Join(dir, "go.mod")); err != nil {
		t.Fatal(err)
	}
}

func TestQuotesLinksAnArchiveOlderThanCheckout(t *testing.T) {
	requireRestoredQuoteArchive(t, "-race=false")
}

func TestQuotesLinksAnInstrumentedArchiveOlderThanCheckout(t *testing.T) {
	requireRestoredQuoteArchive(t, "-race")
}

func requireRestoredQuoteArchive(t *testing.T, mode string) {
	t.Helper()
	checkedOut, err := os.Stat("cache_use_test.go")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := exec.CommandContext(t.Context(), "go", "env", "GOCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	cache := strings.TrimSpace(string(dir)) + string(os.PathSeparator)
	binary := filepath.Join(t.TempDir(), "quotes")
	build := exec.CommandContext(t.Context(), "go", "build", mode, "-mod=readonly", "-x", "-o", binary, "../../cmd/quotes")
	trace, err := build.CombinedOutput()
	if err != nil {
		t.Fatalf("building quotes: %v", err)
	}
	for line := range strings.SplitSeq(string(trace), "\n") {
		if !strings.HasPrefix(line, "packagefile github.com/zeromicro/go-zero/") {
			continue
		}
		_, file, found := strings.Cut(line, "=")
		if !found || !strings.HasPrefix(file, cache) {
			continue
		}
		info, err := os.Stat(file)
		if err == nil && info.Mode().IsRegular() && info.ModTime().Before(checkedOut.ModTime()) {
			return
		}
	}
	t.Fatal("the build did not use a pre-checkout go-zero archive")
}

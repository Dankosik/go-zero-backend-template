package adoptiontest_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestCopyTreeSkip(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	writeModuleFile(t, src, "root.go", "package root\n")
	writeModuleFile(t, src, "root_test.go", "package root\n")
	writeModuleFile(t, src, "keep/nested.go", "package keep\n")
	writeModuleFile(t, src, "keep/nested_test.go", "package keep\n")
	writeModuleFile(t, src, "keep/integration/nested_skip.go", "package skip\n")
	writeModuleFile(t, src, "integration/top_skip.go", "package skip\n")
	writeModuleFile(t, src, "keep/events", "file-named-events\n")
	writeModuleFile(t, src, "events/dir_skip.go", "package events\n")

	t.Run("skipDirsFiltersAtAnyDepthWithoutSkippingFilesOfSameName", func(t *testing.T) {
		t.Parallel()
		dst := filepath.Join(t.TempDir(), "out")
		adoptiontest.CopyTreeSkip(t, src, dst, map[string]bool{
			"integration": true,
			"events":      true,
		})
		for _, want := range []string{"root.go", "root_test.go", "keep/nested.go", "keep/nested_test.go", "keep/events"} {
			if _, err := os.Stat(filepath.Join(dst, want)); err != nil {
				t.Fatalf("missing expected file %s: %v", want, err)
			}
		}
		for _, skipped := range []string{"integration", "keep/integration", "events"} {
			if _, err := os.Stat(filepath.Join(dst, skipped)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("skipped dir %s was copied (err=%v)", skipped, err)
			}
		}
	})

	t.Run("nilSkipDirsCopiesEverything", func(t *testing.T) {
		t.Parallel()
		dst := filepath.Join(t.TempDir(), "out")
		adoptiontest.CopyTreeSkip(t, src, dst, nil)
		for _, want := range []string{"root.go", "root_test.go", "integration/top_skip.go", "events/dir_skip.go"} {
			if _, err := os.Stat(filepath.Join(dst, want)); err != nil {
				t.Fatalf("missing expected file %s: %v", want, err)
			}
		}
	})

	t.Run("skipTestsOmitsTestFilesAndSkippedDirs", func(t *testing.T) {
		t.Parallel()
		dst := filepath.Join(t.TempDir(), "out")
		adoptiontest.CopyTreeSkipTests(t, src, dst, map[string]bool{"integration": true})
		for _, want := range []string{"root.go", "keep/nested.go", "events/dir_skip.go"} {
			if _, err := os.Stat(filepath.Join(dst, want)); err != nil {
				t.Fatalf("missing expected file %s: %v", want, err)
			}
		}
		for _, skipped := range []string{"root_test.go", "keep/nested_test.go", "integration", "keep/integration"} {
			if _, err := os.Stat(filepath.Join(dst, skipped)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("skipped entry %s was copied (err=%v)", skipped, err)
			}
		}
	})
}

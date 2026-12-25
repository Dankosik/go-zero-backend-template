package retained

import (
	"io/fs"
	"maps"
	"slices"
	"strings"
	"testing"
)

type Cases map[string]func(*testing.T, []byte)

func (cases Cases) Check(t *testing.T, dir fs.FS, prefix string) {
	t.Helper()
	entries, err := fs.ReadDir(dir, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if _, ok := cases[name]; !ok && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".json") {
			t.Errorf("%s: missing reader expectation", name)
		}
	}
	if len(cases) == 0 {
		t.Fatal("no retained reader expectations")
	}
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		check := cases[name]
		t.Run(name, func(t *testing.T) {
			if check == nil {
				t.Fatal("missing reader expectation")
			}
			raw, err := fs.ReadFile(dir, name)
			if err != nil {
				t.Fatal(err)
			}
			check(t, raw)
		})
	}
}

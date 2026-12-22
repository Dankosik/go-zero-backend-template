package recovery

import (
	"errors"
	"os"
	"testing"
)

func TestLoadOneConfiguration(t *testing.T) {
	for _, tc := range []struct {
		input string
		valid bool
	}{
		{"WindowSeconds: 0\n", true},
		{`{"WindowSeconds":0}`, true},
		{"", false},
		{"WindowSeconds: 0\n---\nWindowSeconds: 1", false},
		{`{"WindowSeconds":0} {"WindowSeconds":1}`, false},
		{"WindowSeconds: 0\nWindowSeconds: 1", false},
		{"WindowSeconds: 0\nSecret: private-marker", false},
	} {
		var c struct {
			Window *uint32 `yaml:"WindowSeconds"`
		}
		path := t.TempDir() + "/config"
		if err := os.WriteFile(path, []byte(tc.input), 0o600); err != nil {
			t.Fatal(err)
		}
		err := Load(path, &c)
		if tc.valid && (err != nil || c.Window == nil || *c.Window != 0) || !tc.valid && !errors.Is(err, ErrConfig) {
			t.Errorf("load %q: %v", tc.input, err)
		}
	}
}

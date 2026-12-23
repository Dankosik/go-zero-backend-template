package recovery

import (
	"errors"
	"io"
	"os"
	"strings"

	"go.yaml.in/yaml/v2"
)

var ErrConfig = errors.New("recovery_config_invalid")

func Load(path string, target any) error {
	if strings.TrimSpace(path) == "" {
		return ErrConfig
	}
	stat, err := os.Stat(path)
	if err != nil || !stat.Mode().IsRegular() {
		return ErrConfig
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied recovery configuration path
	if err != nil {
		return ErrConfig
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return ErrConfig
	}
	d := yaml.NewDecoder(f)
	d.SetStrict(true)
	if d.Decode(target) != nil || !errors.Is(d.Decode(new(any)), io.EOF) {
		return ErrConfig
	}
	return nil
}

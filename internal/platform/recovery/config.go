package recovery

import (
	"errors"
	"io"
	"os"

	"go.yaml.in/yaml/v2"
)

var ErrConfig = errors.New("recovery_config_invalid")

func Load(path string, target any) error {
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied recovery configuration path
	if err != nil {
		return ErrConfig
	}
	defer func() { _ = f.Close() }()
	d := yaml.NewDecoder(f)
	d.SetStrict(true)
	if d.Decode(target) != nil || !errors.Is(d.Decode(new(any)), io.EOF) {
		return ErrConfig
	}
	return nil
}

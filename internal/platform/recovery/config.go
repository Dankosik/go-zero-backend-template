package recovery

import (
	"errors"
	"io"
	"os"
	"reflect"
	"strings"

	"example.com/backend/internal/platform/strictyaml"
)

var ErrConfig = errors.New("recovery_config_invalid")

func Load(path string, target any) error {
	rv := reflect.ValueOf(target)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return ErrConfig
	}
	f, err := openRegularFile(path, false, ErrConfig)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(f)
	if err != nil {
		return ErrConfig
	}
	if strictyaml.Decode(data, target) != nil {
		return ErrConfig
	}
	return nil
}

func openRegularFile(path string, privateOnly bool, invalidErr error) (*os.File, error) {
	if strings.TrimSpace(path) == "" {
		return nil, invalidErr
	}
	stat, err := os.Stat(path)
	if err != nil || !validFileMode(stat, privateOnly) {
		return nil, invalidErr
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied recovery file path
	if err != nil {
		return nil, invalidErr
	}
	info, err := f.Stat()
	if err != nil || !validFileMode(info, privateOnly) {
		_ = f.Close()
		return nil, invalidErr
	}
	return f, nil
}

func validFileMode(info os.FileInfo, privateOnly bool) bool {
	if !info.Mode().IsRegular() {
		return false
	}
	return !privateOnly || info.Mode().Perm()&0o077 == 0
}

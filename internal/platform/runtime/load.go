package local

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"example.com/backend/internal/platform/strictyaml"
)

func Load(file string, config any) error {
	rv := reflect.ValueOf(config)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return errors.New("expected a non-nil pointer to a configuration struct")
	}
	if ext := strings.ToLower(filepath.Ext(file)); ext != ".yaml" && ext != ".yml" {
		return errors.New("expected a .yaml or .yml configuration")
	}
	if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
		return errors.New("expected a regular configuration file")
	}
	data, err := os.ReadFile(file) //nolint:gosec // G304: operator-configured YAML file path
	if err != nil {
		return err
	}
	fresh := reflect.New(rv.Elem().Type())
	if err := strictyaml.Decode(data, fresh.Interface()); err != nil {
		return err
	}
	if v, ok := reflect.TypeAssert[interface{ Validate() error }](fresh); ok {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	rv.Elem().Set(fresh.Elem())
	return nil
}

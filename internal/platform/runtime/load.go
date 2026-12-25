package local

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/zeromicro/go-zero/core/conf"
	"go.yaml.in/yaml/v2"

	"example.com/backend/internal/platform/runtime/strict"
)

func Load(file string, config any) error {
	data, _, err := readYAML(file, config)
	if err != nil {
		return err
	}
	return conf.LoadFromYamlBytes(data, config)
}

func LoadWithOptional(file string, config any) error {
	_, fields, err := readYAML(file, config)
	if err != nil {
		return err
	}
	normalized, err := yamlToJSON(fields)
	if err != nil {
		return err
	}
	data, err := json.Marshal(normalized)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(
		data,
		config,
		json.RejectUnknownMembers(true),
		json.MatchCaseInsensitiveNames(true),
	); err != nil {
		return err
	}
	if v, ok := config.(interface{ Validate() error }); ok {
		return v.Validate()
	}
	return nil
}

func readYAML(file string, config any) ([]byte, map[any]any, error) {
	if rv := reflect.ValueOf(config); !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, nil, errors.New("expected a non-nil pointer configuration target")
	}
	ext := strings.ToLower(filepath.Ext(file))
	if ext != ".yaml" && ext != ".yml" {
		return nil, nil, errors.New("expected a .yaml or .yml configuration")
	}
	if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
		return nil, nil, errors.New("expected a regular configuration file")
	}
	data, err := os.ReadFile(file) //nolint:gosec // G304: operator-configured YAML file path
	if err != nil {
		return nil, nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var fields map[any]any
	if err := dec.Decode(&fields); err != nil || fields == nil || !errors.Is(dec.Decode(new(any)), io.EOF) {
		return nil, nil, errors.New("expected one YAML mapping with unique keys")
	}
	if !validKeys(reflect.TypeOf(config), fields) {
		return nil, nil, errors.New("unknown or ambiguous configuration field")
	}
	return data, fields, nil
}

func validKeys(t reflect.Type, value any) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch v := value.(type) {
	case map[any]any:
		seen := make(map[string]bool, len(v))
		for raw, child := range v {
			name, ok := raw.(string)
			if !ok {
				return false
			}
			key, ok := strict.LowerASCII(name)
			if !ok || seen[key] {
				return false
			}
			seen[key] = true
			if field := fieldType(t, key); field == nil || !validKeys(field, child) {
				return false
			}
		}
	case []any:
		if t.Kind() != reflect.Slice && t.Kind() != reflect.Array {
			return false
		}
		for _, child := range v {
			if !validKeys(t.Elem(), child) {
				return false
			}
		}
	}
	return true
}

func fieldType(t reflect.Type, key string) reflect.Type {
	if t.Kind() == reflect.Map {
		return t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	for _, field := range reflect.VisibleFields(t) {
		if !field.IsExported() || field.Anonymous {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "" {
			name = field.Name
		}
		lower, ok := strict.LowerASCII(name)
		if name != "-" && ok && lower == key {
			return field.Type
		}
	}
	return nil
}

func yamlToJSON(value any) (any, error) {
	switch v := value.(type) {
	case map[any]any:
		out := make(map[string]any, len(v))
		for raw, child := range v {
			name, ok := raw.(string)
			if !ok {
				return nil, errors.New("unknown or ambiguous configuration field")
			}
			converted, err := yamlToJSON(child)
			if err != nil {
				return nil, err
			}
			out[name] = converted
		}
		return out, nil
	case []any:
		out := make([]any, len(v))
		for i, child := range v {
			converted, err := yamlToJSON(child)
			if err != nil {
				return nil, err
			}
			out[i] = converted
		}
		return out, nil
	default:
		return value, nil
	}
}

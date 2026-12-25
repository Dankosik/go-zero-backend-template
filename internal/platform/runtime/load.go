package local

import (
	"bytes"
	jsonv1 "encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/zeromicro/go-zero/core/conf"
	"go.yaml.in/yaml/v2"
)

func Load(file string, config any) error {
	data, err := readYAMLAsJSON(file, config)
	if err != nil {
		return err
	}
	probe := reflect.New(reflect.TypeOf(config).Elem()).Interface()
	if err := strictUnmarshal(data, probe); err != nil {
		return err
	}
	return conf.LoadFromJsonBytes(data, config)
}

func LoadWithOptional(file string, config any) error {
	data, err := readYAMLAsJSON(file, config)
	if err != nil {
		return err
	}
	if err := strictUnmarshal(data, config); err != nil {
		return err
	}
	if v, ok := config.(interface{ Validate() error }); ok {
		return v.Validate()
	}
	return nil
}

func strictUnmarshal(data []byte, dst any) error {
	return jsonv2.Unmarshal(
		data,
		dst,
		jsonv2.RejectUnknownMembers(true),
		jsonv2.MatchCaseInsensitiveNames(true),
		jsonv1.MatchCaseSensitiveDelimiter(true),
	)
}

func readYAMLAsJSON(file string, config any) ([]byte, error) {
	if rv := reflect.ValueOf(config); !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, errors.New("expected a non-nil pointer configuration target")
	}
	ext := strings.ToLower(filepath.Ext(file))
	if ext != ".yaml" && ext != ".yml" {
		return nil, errors.New("expected a .yaml or .yml configuration")
	}
	if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("expected a regular configuration file")
	}
	data, err := os.ReadFile(file) //nolint:gosec // G304: operator-configured YAML file path
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var fields map[any]any
	if err := dec.Decode(&fields); err != nil || fields == nil || !errors.Is(dec.Decode(new(any)), io.EOF) {
		return nil, errors.New("expected one YAML mapping with unique keys")
	}
	normalized, err := yamlToJSON(fields)
	if err != nil {
		return nil, err
	}
	return jsonv2.Marshal(normalized)
}

func yamlToJSON(value any) (any, error) {
	switch v := value.(type) {
	case map[any]any:
		out := make(map[string]any, len(v))
		seen := make(map[string]bool, len(v))
		for raw, child := range v {
			name, ok := raw.(string)
			if !ok {
				return nil, errors.New("unknown or ambiguous configuration field")
			}
			key := strings.ToLower(name)
			if seen[key] {
				return nil, errors.New("unknown or ambiguous configuration field")
			}
			seen[key] = true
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

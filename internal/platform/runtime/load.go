package local

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v3"

	"example.com/backend/internal/platform/regfile"
)

const maxConfigBytes = 1 << 20

func Load[T any](file string, config *T) error {
	if config == nil || reflect.TypeFor[T]().Kind() != reflect.Struct {
		return errors.New("expected a non-nil pointer to a configuration struct")
	}
	if ext := strings.ToLower(filepath.Ext(file)); ext != ".yaml" && ext != ".yml" {
		return errors.New("expected a .yaml or .yml configuration")
	}
	data, err := regfile.Read(file, maxConfigBytes)
	if errors.Is(err, regfile.ErrNotRegular) {
		return errors.New("expected a regular configuration file")
	}
	if err != nil {
		return err
	}
	var fresh T
	if err := decodeStrictMapping(data, &fresh); err != nil {
		return err
	}
	if v, ok := any(&fresh).(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	*config = fresh
	return nil
}

func decodeStrictMapping(data []byte, target any) error {
	docDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := docDec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return errors.New("invalid YAML syntax")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 ||
		doc.Content[0].Kind != yaml.MappingNode || len(doc.Content[0].Content) == 0 {
		return errors.New("expected a non-empty mapping in YAML configuration")
	}
	if err := docDec.Decode(new(yaml.Node)); err == nil {
		return errors.New("multiple YAML documents")
	} else if !errors.Is(err, io.EOF) {
		return errors.New("invalid YAML syntax")
	}
	if err := validateMappingKeys(doc.Content[0]); err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(target); err != nil {
		return errors.New("YAML does not match configuration schema")
	}
	return nil
}

func validateMappingKeys(n *yaml.Node) error {
	switch n.Kind {
	case yaml.SequenceNode:
		for _, child := range n.Content {
			if err := validateMappingKeys(child); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		seen := make(map[string]struct{}, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			line := k.Line
			if k.Kind == yaml.AliasNode && k.Alias != nil {
				k = k.Alias
			}
			if k.Value == "<<" {
				return fmt.Errorf("unsupported YAML merge key at line %d", line)
			}
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return fmt.Errorf("expected YAML string key at line %d", line)
			}
			if _, dup := seen[k.Value]; dup {
				return fmt.Errorf("duplicate key at line %d", line)
			}
			seen[k.Value] = struct{}{}
			if err := validateMappingKeys(n.Content[i+1]); err != nil {
				return err
			}
		}
	default:
	}
	return nil
}

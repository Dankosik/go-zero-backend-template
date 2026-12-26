package local

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v3"

	"example.com/backend/internal/platform/regfile"
)

const maxConfigBytes = 1 << 20

func Load(file string, config any) error {
	rv := reflect.ValueOf(config)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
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
	fresh := reflect.New(rv.Elem().Type())
	if err := decodeStrictMapping(data, fresh.Interface()); err != nil {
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

func decodeStrictMapping(data []byte, target any) error {
	const invalidMapping = "expected one non-empty YAML mapping with unique string keys"
	docDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := docDec.Decode(&doc); err != nil ||
		doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		return errors.New(invalidMapping)
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode || len(root.Content) == 0 ||
		!errors.Is(docDec.Decode(new(yaml.Node)), io.EOF) || !validMappingKeys(root) {
		return errors.New(invalidMapping)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	return dec.Decode(target)
}

func validMappingKeys(n *yaml.Node) bool {
	switch n.Kind {
	case yaml.SequenceNode:
		for _, child := range n.Content {
			if !validMappingKeys(child) {
				return false
			}
		}
	case yaml.MappingNode:
		seen := make(map[string]struct{}, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Kind == yaml.AliasNode && k.Alias != nil {
				k = k.Alias
			}
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" || k.Value == "<<" {
				return false
			}
			if _, dup := seen[k.Value]; dup {
				return false
			}
			seen[k.Value] = struct{}{}
			if !validMappingKeys(n.Content[i+1]) {
				return false
			}
		}
	default:
	}
	return true
}

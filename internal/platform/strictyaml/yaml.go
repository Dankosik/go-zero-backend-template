package strictyaml

import (
	"bytes"
	"errors"
	"io"
	"reflect"

	"go.yaml.in/yaml/v3"
)

func Decode(data []byte, target any) error {
	rv := reflect.ValueOf(target)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return errors.New("expected a non-nil pointer to a configuration struct")
	}
	docDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := docDec.Decode(&doc); err != nil ||
		doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 ||
		doc.Content[0].Kind != yaml.MappingNode || len(doc.Content[0].Content) == 0 ||
		!errors.Is(docDec.Decode(new(yaml.Node)), io.EOF) || !uniqueKeys(doc.Content[0]) {
		return errors.New("expected one non-empty YAML mapping with unique string keys")
	}
	fresh := reflect.New(rv.Elem().Type())
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(fresh.Interface()); err != nil {
		return err
	}
	rv.Elem().Set(fresh.Elem())
	return nil
}

func uniqueKeys(n *yaml.Node) bool {
	switch n.Kind {
	case yaml.SequenceNode:
		for _, child := range n.Content {
			if !uniqueKeys(child) {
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
			if !uniqueKeys(n.Content[i+1]) {
				return false
			}
		}
	default:
	}
	return true
}

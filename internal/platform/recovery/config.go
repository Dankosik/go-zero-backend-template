package recovery

import (
	"bytes"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v3"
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
	docDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := docDec.Decode(&doc); err != nil ||
		doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 ||
		doc.Content[0].Kind != yaml.MappingNode || len(doc.Content[0].Content) == 0 ||
		!errors.Is(docDec.Decode(new(yaml.Node)), io.EOF) || !uniqueKeys(doc.Content[0]) {
		return ErrConfig
	}
	fresh := reflect.New(rv.Elem().Type())
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if d.Decode(fresh.Interface()) != nil {
		return ErrConfig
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

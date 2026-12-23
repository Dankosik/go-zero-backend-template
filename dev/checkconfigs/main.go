package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v2"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	files, err := listFiles(ctx)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	var errs []error
	for _, path := range files {
		data, err := root.ReadFile(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", path, err))
			continue
		}
		if err := checkText(path, data); err != nil {
			errs = append(errs, err)
			continue
		}
		switch strings.ToLower(filepath.Ext(path)) {
		case ".yaml", ".yml":
			if err := checkYAML(path, data); err != nil {
				errs = append(errs, err)
			}
		case ".json":
			if err := checkJSON(path, data); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func listFiles(ctx context.Context) ([]string, error) {
	cmd := exec.CommandContext(ctx, "git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", "*.yaml", "*.yml", "*.json")
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var files []string
	for entry := range bytes.SplitSeq(out, []byte{0}) {
		if len(entry) == 0 {
			continue
		}
		files = append(files, string(entry))
	}
	return files, nil
}

func checkText(path string, data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("%s: empty file", path)
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("%s: invalid UTF-8", path)
	}
	if bytes.ContainsRune(data, '\r') {
		return fmt.Errorf("%s: contains CR line ending", path)
	}
	if data[len(data)-1] != '\n' {
		return fmt.Errorf("%s: missing final newline", path)
	}
	for i, line := range bytes.Split(data[:len(data)-1], []byte{'\n'}) {
		if len(line) > 0 && (line[len(line)-1] == ' ' || line[len(line)-1] == '\t') {
			return fmt.Errorf("%s:%d: trailing whitespace", path, i+1)
		}
	}
	return nil
}

func checkYAML(path string, data []byte) error {
	if bytes.ContainsRune(data, '\t') {
		return fmt.Errorf("%s: contains tab character", path)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return fmt.Errorf("%s: invalid YAML: %w", path, err)
	}
	if doc == nil {
		return fmt.Errorf("%s: empty YAML document", path)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s: expected single YAML document", path)
	}
	return nil
}

func checkJSON(path string, data []byte) error {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	if _, err := dec.ReadValue(); err != nil {
		return fmt.Errorf("%s: invalid JSON: %w", path, err)
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s: trailing data after JSON value", path)
	}
	if path == ".github/renovate.json" {
		var cfg struct {
			Schema  string   `json:"$schema"`
			Extends []string `json:"extends"`
		}
		if err := json.Unmarshal(data, &cfg); err != nil {
			return fmt.Errorf("%s: invalid renovate config: %w", path, err)
		}
		if cfg.Schema == "" || len(cfg.Extends) == 0 {
			return fmt.Errorf("%s: renovate config must define $schema and extends", path)
		}
	}
	return nil
}

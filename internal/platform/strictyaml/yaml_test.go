package strictyaml_test

import (
	"testing"

	"example.com/backend/internal/platform/strictyaml"
)

type sampleConfig struct {
	Host   string `yaml:"Host"`
	Nested struct {
		Port int `yaml:"Port"`
	} `yaml:"Nested"`
	Items []struct {
		Name string `yaml:"Name"`
	} `yaml:"Items"`
}

func TestDecodeAcceptsStrictMappingAndRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	var cfg sampleConfig
	valid := []byte("Host: 127.0.0.1\nNested:\n  Port: 8080\nItems:\n  - Name: first\n")
	if err := strictyaml.Decode(valid, &cfg); err != nil {
		t.Fatalf("Decode(valid) = %v, want nil", err)
	}
	if cfg.Host != "127.0.0.1" || cfg.Nested.Port != 8080 || len(cfg.Items) != 1 || cfg.Items[0].Name != "first" {
		t.Fatalf("unexpected decoded config: %+v", cfg)
	}

	var nilCfg *sampleConfig
	for _, tc := range []struct {
		name   string
		target any
	}{
		{"nil_interface", nil},
		{"non_pointer", sampleConfig{}},
		{"nil_pointer", nilCfg},
		{"pointer_to_map", new(map[string]any)},
	} {
		t.Run("target/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if err := strictyaml.Decode(valid, tc.target); err == nil {
				t.Fatalf("Decode(%s) = nil, want error", tc.name)
			}
		})
	}

	for _, tc := range []struct {
		name string
		data string
	}{
		{"empty", ""},
		{"empty_mapping", "{}"},
		{"scalar", "hello"},
		{"sequence", "- one\n- two\n"},
		{"multi_document", "Host: a\n---\nHost: b\n"},
		{"duplicate_top_key", "Host: a\nHost: b\n"},
		{"duplicate_nested_key", "Host: a\nNested:\n  Port: 1\n  Port: 2\n"},
		{"duplicate_sequence_mapping_key", "Host: a\nItems:\n  - Name: a\n    Name: b\n"},
		{"duplicate_alias_key", "Host: &h a\n*h: b\n"},
		{"merge_key", "Base: &b\n  Host: a\n<<: *b\n"},
		{"non_string_key", "123: a\n"},
		{"unknown_field", "Host: a\nExtra: 1\n"},
		{"wrong_case_field", "host: a\n"},
	} {
		t.Run("input/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got := sampleConfig{Host: "preserved"}
			if err := strictyaml.Decode([]byte(tc.data), &got); err == nil {
				t.Fatalf("Decode(%s) = nil, want error", tc.name)
			}
			if got.Host != "preserved" {
				t.Fatalf("Decode(%s) mutated target on error: got %+v", tc.name, got)
			}
		})
	}
}

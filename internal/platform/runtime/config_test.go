package local

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type ownerConfig struct {
	Config `yaml:",inline"`
	Peers  struct {
		Rates Peer `yaml:"Rates"`
	} `yaml:"Peers"`
	Display struct {
		Prefix string `yaml:"Prefix"`
	} `yaml:"Display"`
}

func (c ownerConfig) Validate() error { return c.Peers.Rates.Validate(c.Config) }

func TestServerConfig(t *testing.T) {
	const valid = `Profile: local
ListenOn: 127.0.0.1:8080
TimeoutMillis: 1000
MaxConcurrent: 32
MaxBytes: 512
Peers:
  Rates:
    Target: 127.0.0.1:8081
    TimeoutMillis: 500
Display:
  Prefix: public
`
	file := filepath.Join(t.TempDir(), "service.yaml")
	for _, tc := range []struct {
		name, input string
		accept      bool
	}{
		{"owner", valid, true},
		{"document end marker", valid + "...\n", true},
		{"extra", valid + "MaxBytez: 256\n", false},
		{"embedded name", valid + "Config: {}\n", false},
		{"unknown child", valid + "  Suffix: public\n", false},
		{"missing required", strings.Replace(valid, "MaxBytes: 512\n", "", 1), false},
		{"wrong case listenon", strings.Replace(valid, "ListenOn", "listenon", 1), false},
		{"wrong case maxbytes", strings.Replace(valid, "MaxBytes", "maxbytes", 1), false},
		{"wrong case peer", strings.Replace(valid, "Rates:", "rates:", 1), false},
		{"wrong case nested", strings.Replace(valid, "Prefix:", "prefix:", 1), false},
		{"missing", strings.Replace(valid, "MaxBytes", "MaxBytez", 1), false},
		{"duplicate", valid + "MaxBytes: 256\n", false},
		{"duplicate case", valid + "maxbytes: 256\n", false},
		{"nested duplicate", valid + "  Prefix: private\n", false},
		{"nested case", valid + "  prefix: private\n", false},
		{"ambiguous peer", strings.Replace(valid, "  Rates:", "  rates: {Target: 127.0.0.1:8083, TimeoutMillis: 400}\n  Rates:", 1), false},
		{"ambiguous target", strings.Replace(valid, "    Target:", "    target: 127.0.0.1:8083\n    Target:", 1), false},
		{"ambiguous timeout", strings.Replace(valid, "    TimeoutMillis:", "    timeoutmillis: 400\n    TimeoutMillis:", 1), false},
		{"merged duplicate", valid + "  <<: {Prefix: private}\n", false},
		{"merged wrong case", valid + "  <<: {prefix: private}\n", false},
		{"second", valid + "---\nMaxBytes: 256\n", false},
		{"trailing empty doc", valid + "---\n", false},
		{"self", strings.Replace(valid, "8081", "8080", 1), false},
		{"address", strings.Replace(valid, "127.0.0.1", "0.0.0.0", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			var c ownerConfig
			err := Load(file, &c)
			want := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 500}
			if (err == nil) != tc.accept || err == nil && (c.MaxBytes != 512 || c.Display.Prefix != "public" || c.Peers.Rates != want) {
				t.Errorf("%s: config=%+v err=%v", tc.name, c, err)
			}
		})
	}
}

func TestLoadReportsYAMLFailureWithoutInput(t *testing.T) {
	file := filepath.Join(t.TempDir(), "private-config.yaml")
	for _, tc := range []struct{ input, want string }{
		{"Limit: [private", "syntax"},
		{"Limit: 1\n---\nLimit: [private", "syntax"},
		{"# private", "non-empty mapping"},
		{"Limit: 1\n---\nprivate: 2", "multiple"},
		{"private: 1\nprivate: 2", "duplicate key at line 2"},
		{"Keys: [ {1: private} ]", "string key at line 1"},
		{"<<: {Limit: private}", "merge key at line 1"},
		{"Limit: private", "schema"},
	} {
		if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
			t.Fatal(err)
		}
		var cfg struct {
			Limit int `yaml:"Limit"`
		}
		if err := Load(file, &cfg); err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private") {
			t.Errorf("Load(%q) = %v, want safe diagnostic containing %q", tc.input, err, tc.want)
		}
	}
}

func TestLoadNestedSettings(t *testing.T) {
	type target struct {
		Address string `yaml:"Host"`
	}
	file := filepath.Join(t.TempDir(), "service.yml")
	for _, tc := range []struct {
		entry string
		valid bool
	}{
		{"Host: example.org", true},
		{"host: example.org", false},
		{"Host: example.org, Host: other.org", false},
		{"Host: example.org, HOST: other.org", false},
		{"Host: example.org, Address: other.org", false},
		{"Host: example.org, wrong: 0", false},
	} {
		data := "Group:\n  Targets:\n    - {" + tc.entry + "}\n"
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		var c struct {
			Group struct {
				Targets []target `yaml:"Targets"`
			} `yaml:"Group"`
		}
		err := Load(file, &c)
		if (err == nil) != tc.valid || err == nil && (len(c.Group.Targets) != 1 || c.Group.Targets[0].Address != "example.org") {
			t.Errorf("%s: config=%+v err=%v", tc.entry, c, err)
		}
	}
}

func TestLoadRejectsOversizeConfigWithoutPublishing(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 10\n#"+strings.Repeat("x", 1<<20)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := struct {
		Limit int `yaml:"Limit"`
	}{Limit: 5}
	if err := Load(file, &cfg); err == nil || strings.Contains(err.Error(), file) || cfg.Limit != 5 {
		t.Fatalf("oversized YAML returned %v, limit=%d", err, cfg.Limit)
	}
}

func TestLoadRequiresRegularNonEmptyYAMLMapping(t *testing.T) {
	type limitConfig struct {
		Limit int `yaml:"Limit"`
	}
	for _, ext := range []string{".yaml", ".yml"} {
		file := filepath.Join(t.TempDir(), "service"+ext)
		if err := os.WriteFile(file, []byte("Limit: 10\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var c limitConfig
		if err := Load(file, &c); err != nil || c.Limit != 10 {
			t.Fatalf("Load(%s) = (%+v, %v), want Limit=10", ext, c, err)
		}
	}
	for _, input := range []string{"", "# comment only\n", "null\n", "~\n", "---\n", "{}\n", "123\n", "\"scalar\"\n", "- item\n"} {
		file := filepath.Join(t.TempDir(), "service.yaml")
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		var c limitConfig
		if err := Load(file, &c); err == nil {
			t.Errorf("accepted non-mapping or empty document %q", input)
		}
	}
	for _, ext := range []string{".json", ".json5", ".toml", ""} {
		file := filepath.Join(t.TempDir(), "service"+ext)
		data := `{"Limit": 10}`
		if ext == ".toml" {
			data = "Limit = 10"
		}
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		var c limitConfig
		if Load(file, &c) == nil {
			t.Errorf("accepted %q input", ext)
		}
	}
	dir := filepath.Join(t.TempDir(), "dir.yaml")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	var c limitConfig
	if Load(dir, &c) == nil {
		t.Error("accepted directory named dir.yaml")
	}
	if Load(filepath.Join(t.TempDir(), "missing.yaml"), &c) == nil {
		t.Error("accepted missing file")
	}
}

func TestLoadProtectedServer(t *testing.T) {
	const valid = `ListenOn: 0.0.0.0:8443
TimeoutMillis: 5000
ShutdownWaitMillis: 7000
MaxConcurrent: 32
MaxBytes: 4096
`
	file := filepath.Join(t.TempDir(), "server.yaml")
	for _, input := range []string{
		valid + "Profile: local\n",
		strings.Replace(valid, "ShutdownWaitMillis: 7000\n", "", 1),
		strings.Replace(valid, "7000", "6999", 1),
		strings.Replace(valid, "5000", "9223372036854775807", 1),
		strings.Replace(valid, "7000", "9223372036854775808", 1),
		valid,
	} {
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		var c struct {
			Server `yaml:",inline"`
		}
		if err := Load(file, &c); (err == nil) != (input == valid) {
			t.Errorf("config %q: %v", input, err)
		}
	}
}

func TestConfigValidateBounds(t *testing.T) {
	minimum := Config{Profile: "local", ListenOn: "127.0.0.1:1", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	maximum := Config{Profile: "local", ListenOn: "127.0.0.1:65535", TimeoutMillis: 2000, MaxBytes: 1 << 20, MaxConcurrent: 1024}
	for _, c := range []Config{minimum, maximum} {
		if err := c.Validate(); err != nil {
			t.Errorf("rejected valid boundary %+v: %v", c, err)
		}
	}
	for name, invalidate := range map[string]func(*Config){
		"profile":          func(c *Config) { c.Profile = "production" },
		"short timeout":    func(c *Config) { c.TimeoutMillis = 99 },
		"long timeout":     func(c *Config) { c.TimeoutMillis = 2001 },
		"small body limit": func(c *Config) { c.MaxBytes = 255 },
		"large body limit": func(c *Config) { c.MaxBytes = 1<<20 + 1 },
		"no concurrency":   func(c *Config) { c.MaxConcurrent = 0 },
		"high concurrency": func(c *Config) { c.MaxConcurrent = 1025 },
	} {
		c := minimum
		invalidate(&c)
		if c.Validate() == nil {
			t.Errorf("accepted %s: %+v", name, c)
		}
	}
}

func TestLocalEndpointsRequireCanonicalLoopback(t *testing.T) {
	c := Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	for _, address := range []string{
		"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:08081",
		"localhost:8081", "0.0.0.0:8081", "127.0.0.2:8081", "[::1]:8081",
		"[::ffff:127.0.0.1]:8081", "dns:///127.0.0.1:8081",
	} {
		listener := c
		listener.ListenOn = address
		if listener.Validate() == nil {
			t.Errorf("accepted listener %q", address)
		}
		peer := Peer{Target: address, TimeoutMillis: 25}
		if peer.Validate(c) == nil {
			t.Errorf("accepted peer %q", address)
		}
	}
}

func TestPeerValidate(t *testing.T) {
	c := Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1}
	peer := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 25}
	for _, tc := range []struct {
		caller  int64
		timeout int64
		valid   bool
	}{
		{100, 24, false},
		{100, 25, true},
		{100, 50, true},
		{100, 51, false},
		{2000, 1950, true},
		{2000, 1951, false},
	} {
		caller := c
		caller.TimeoutMillis = tc.caller
		p := peer
		p.TimeoutMillis = tc.timeout
		if err := p.Validate(caller); (err == nil) != tc.valid {
			t.Errorf("caller %dms, peer %dms: expected valid=%t, got %v", tc.caller, tc.timeout, tc.valid, err)
		}
	}
	self := Peer{Target: c.ListenOn, TimeoutMillis: 25}
	if self.Validate(c) == nil {
		t.Error("accepted caller as its own peer")
	}
	c.Profile = "production"
	if peer.Validate(c) == nil {
		t.Error("accepted peer for an invalid caller")
	}
}

func TestLoadRejectsInvalidTargets(t *testing.T) {
	type limitConfig struct {
		Limit int `yaml:"Limit"`
	}
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 10\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var valid limitConfig
	if err := Load(file, &valid); err != nil || valid.Limit != 10 {
		t.Fatalf("Load valid target = (%+v, %v), want Limit=10", valid, err)
	}
	var typedNil *limitConfig
	if Load(file, typedNil) == nil || Load(file, new(int)) == nil || Load(file, new(map[string]any)) == nil {
		t.Error("Load accepted a nil or non-struct target")
	}
}

func TestLoadStrictnessPointersMapsAndSideEffectFree(t *testing.T) {
	type optionalBlock struct {
		Enabled bool  `yaml:"Enabled"`
		Limit   int64 `yaml:"Limit"`
	}
	type optionalConfig struct {
		Config   `yaml:",inline"`
		Optional *optionalBlock    `yaml:"Optional"`
		Labels   map[string]string `yaml:"Labels"`
		Ignored  string            `yaml:"-"`
	}
	const valid = `Profile: local
ListenOn: 127.0.0.1:8080
TimeoutMillis: 1000
MaxConcurrent: 32
MaxBytes: 512
`
	file := filepath.Join(t.TempDir(), "optional.yaml")
	for _, tc := range []struct {
		name      string
		input     string
		accept    bool
		wantOpt   bool
		wantLimit int64
	}{
		{"omitted pointer", valid, true, false, 0},
		{"null pointer", valid + "Optional: null\n", true, false, 0},
		{"present pointer", valid + "Optional:\n  Enabled: true\n  Limit: 42\n", true, true, 42},
		{"map keys", valid + "Labels:\n  Env: dev\n", true, false, 0},
		{"lowercase field", strings.Replace(valid, "MaxBytes", "maxbytes", 1), false, false, 0},
		{"unknown field", valid + "Extra: 1\n", false, false, 0},
		{"embedded struct name", valid + "Config: {}\n", false, false, 0},
		{"ignored yaml tag", valid + "Ignored: secret\n", false, false, 0},
		{"delimiter mismatch", strings.Replace(valid, "MaxBytes", "max_bytes", 1), false, false, 0},
		{"unicode long-s mismatch", strings.Replace(valid, "MaxBytes", "MaxByte\u017f", 1), false, false, 0},
		{"unicode kelvin mismatch", strings.Replace(valid, "TimeoutMillis", "TimeoutMilli\u212a", 1), false, false, 0},
		{"duplicate field", valid + "MaxBytes: 256\n", false, false, 0},
		{"second document", valid + "---\nProfile: local\n", false, false, 0},
		{"nested struct duplicate", valid + "Optional:\n  Enabled: true\n  Limit: 1\n  Limit: 2\n", false, false, 0},
		{"map duplicate", valid + "Labels:\n  Env: prod\n  Env: dev\n", false, false, 0},
		{"map alias duplicate", valid + "Labels:\n  &k Env: prod\n  *k: dev\n", false, false, 0},
		{"non-string top key", valid + "1: bad\n", false, false, 0},
		{"non-string map key", valid + "Labels:\n  1: bad\n", false, false, 0},
		{"merged duplicate", valid + "<<: {MaxBytes: 256}\n", false, false, 0},
		{"quoted merge key", valid + "\"<<\": {MaxBytes: 256}\n", false, false, 0},
		{"int64 overflow", valid + "Optional:\n  Enabled: true\n  Limit: 9223372036854775808\n", false, false, 0},
		{"validate failure", strings.Replace(valid, "Profile: local", "Profile: production", 1), false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			initial := optionalConfig{
				Profile:  "sentinel",
				MaxBytes: 999,
				Labels:   map[string]string{"Keep": "yes"},
			}
			c := initial
			err := Load(file, &c)
			if (err == nil) != tc.accept {
				t.Fatalf("Load = %v, want accept=%t (config=%+v)", err, tc.accept, c)
			}
			if !tc.accept {
				if !reflect.DeepEqual(c, initial) {
					t.Fatalf("failed Load mutated target: got %+v, want %+v", c, initial)
				}
				return
			}
			if c.Labels["Keep"] != "" {
				t.Fatal("Load merged configuration with previous state")
			}
			if (c.Optional != nil) != tc.wantOpt {
				t.Fatalf("Optional = %+v, want present=%t", c.Optional, tc.wantOpt)
			}
			if tc.wantOpt && (!c.Optional.Enabled || c.Optional.Limit != tc.wantLimit) {
				t.Fatalf("Optional = %+v, want Enabled=true Limit=%d", c.Optional, tc.wantLimit)
			}
		})
	}
}

func TestParseConfigFlag(t *testing.T) {
	for _, tc := range []struct {
		name        string
		defaultFile string
		args        []string
		want        string
		ok          bool
	}{
		{"uses_default", "etc/app.yaml", nil, "etc/app.yaml", true},
		{"explicit_flag", "etc/app.yaml", []string{"-f", "custom.yaml"}, "custom.yaml", true},
		{"explicit_equals_no_default", "", []string{"-f=custom.yaml"}, "custom.yaml", true},
		{"missing_when_no_default", "", nil, "", false},
		{"blank_default", "   ", nil, "", false},
		{"blank_flag_value", "etc/app.yaml", []string{"-f", ""}, "", false},
		{"whitespace_flag_value", "etc/app.yaml", []string{"-f", " \t "}, "", false},
		{"duplicate_flag", "etc/app.yaml", []string{"-f", "a.yaml", "-f", "b.yaml"}, "", false},
		{"extra_positional_arg", "etc/app.yaml", []string{"-f", "a.yaml", "extra"}, "", false},
		{"positional_only", "etc/app.yaml", []string{"extra"}, "", false},
		{"unknown_flag", "etc/app.yaml", []string{"-x", "1"}, "", false},
		{"help_flag", "etc/app.yaml", []string{"-h"}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseConfigFlag("sample", tc.defaultFile, tc.args)
			if (err == nil) != tc.ok || got != tc.want {
				t.Fatalf("ParseConfigFlag(%q, %q) = (%q, %v), want (%q, ok=%t)", tc.defaultFile, tc.args, got, err, tc.want, tc.ok)
			}
		})
	}
}

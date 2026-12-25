package local

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type ownerConfig struct {
	Config
	Peers   struct{ Rates Peer }
	Display struct{ Prefix string }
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
		{"extra", valid + "MaxBytez: 256\n", false},
		{"embedded name", valid + "Config: {}\n", false},
		{"unknown child", valid + "  Suffix: public\n", false},
		{"missing required", strings.Replace(valid, "MaxBytes: 512\n", "", 1), false},
		{"case", strings.Replace(valid, "MaxBytes", "maxbytes", 1), true},
		{"missing", strings.Replace(valid, "MaxBytes", "MaxBytez", 1), false},
		{"duplicate", valid + "MaxBytes: 256\n", false},
		{"duplicate case", valid + "maxbytes: 256\n", false},
		{"nested duplicate", valid + "  Prefix: private\n", false},
		{"nested case", valid + "  prefix: private\n", false},
		{"lowercase peer", strings.Replace(valid, "Rates:", "rates:", 1), true},
		{"ambiguous peer", strings.Replace(valid, "  Rates:", "  rates: {Target: 127.0.0.1:8083, TimeoutMillis: 400}\n  Rates:", 1), false},
		{"ambiguous target", strings.Replace(valid, "    Target:", "    target: 127.0.0.1:8083\n    Target:", 1), false},
		{"ambiguous timeout", strings.Replace(valid, "    TimeoutMillis:", "    timeoutmillis: 400\n    TimeoutMillis:", 1), false},
		{"merged ambiguity", valid + "  <<: {prefix: private}\n", false},
		{"second", valid + "---\nMaxBytes: 256\n", false},
		{"self", strings.Replace(valid, "8081", "8080", 1), false},
		{"address", strings.Replace(valid, "127.0.0.1", "0.0.0.0", 1), false},
	} {
		if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
			t.Fatal(err)
		}
		var c ownerConfig
		err := Load(file, &c)
		want := Peer{Target: "127.0.0.1:8081", TimeoutMillis: 500}
		if (err == nil) != tc.accept || err == nil && (c.MaxBytes != 512 || c.Display.Prefix != "public" || c.Peers.Rates != want) {
			t.Errorf("%s: config=%+v err=%v", tc.name, c, err)
		}
	}
}

func TestLoadNestedSettings(t *testing.T) {
	type target struct {
		Address string `json:"Host"`
	}
	file := filepath.Join(t.TempDir(), "service.yml")
	for _, tc := range []struct {
		entry string
		valid bool
	}{
		{"host: example.org", true},
		{"Host: example.org, HOST: other.org", false},
		{"Host: example.org, Address: other.org", false},
		{"Host: example.org, wrong: 0", false},
	} {
		data := "Group:\n  Targets:\n    - {" + tc.entry + "}\n"
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		var c struct{ Group struct{ Targets []target } }
		err := Load(file, &c)
		if (err == nil) != tc.valid || err == nil && (len(c.Group.Targets) != 1 || c.Group.Targets[0].Address != "example.org") {
			t.Errorf("%s: config=%+v err=%v", tc.entry, c, err)
		}
	}
}

func TestLoadRequiresYAML(t *testing.T) {
	for _, input := range []string{"null\n", "~\n"} {
		file := filepath.Join(t.TempDir(), "service.yaml")
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := LoadWithOptional(file, &struct{}{}); err == nil {
			t.Error("accepted a null document")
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
		var c struct{ Limit int }
		if Load(file, &c) == nil {
			t.Errorf("accepted %q input", ext)
		}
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
		var c struct{ Server }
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

func TestLoadRejectsNilTarget(t *testing.T) {
	file := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(file, []byte("Limit: 10\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var typedNil *struct{ Limit int }
	for _, target := range []any{nil, typedNil, struct{ Limit int }{}} {
		if Load(file, target) == nil {
			t.Errorf("Load accepted invalid target %T", target)
		}
		if LoadWithOptional(file, target) == nil {
			t.Errorf("LoadWithOptional accepted invalid target %T", target)
		}
	}
}

func TestLoadWithOptionalStrictnessAndNilPointers(t *testing.T) {
	type optionalBlock struct {
		Enabled bool
		Limit   int64
	}
	type optionalConfig struct {
		Config
		Optional *optionalBlock
		Labels   map[string]string
		Ignored  string `json:"-"`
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
		{"lowercase field", strings.Replace(valid, "MaxBytes", "maxbytes", 1), true, false, 0},
		{"present pointer", valid + "Optional:\n  Enabled: true\n  Limit: 42\n", true, true, 42},
		{"map keys", valid + "Labels:\n  Env: dev\n", true, false, 0},
		{"unknown field", valid + "Extra: 1\n", false, false, 0},
		{"embedded struct name", valid + "Config: {}\n", false, false, 0},
		{"ignored json tag", valid + "Ignored: secret\n", false, false, 0},
		{"delimiter mismatch", strings.Replace(valid, "MaxBytes", "max_bytes", 1), false, false, 0},
		{"unicode fold mismatch", strings.Replace(valid, "MaxBytes", "MaxByte\u017f", 1), false, false, 0},
		{"kelvin fold map key", valid + "Labels:\n  \u212aey: dev\n", false, false, 0},
		{"duplicate field", valid + "MaxBytes: 256\n", false, false, 0},
		{"case collision", valid + "maxbytes: 256\n", false, false, 0},
		{"map case collision", valid + "Labels:\n  Env: prod\n  env: dev\n", false, false, 0},
		{"non-string key", valid + "1: bad\n", false, false, 0},
		{"merged case collision", valid + "<<: {maxbytes: 256}\n", false, false, 0},
		{"int64 overflow", valid + "Optional:\n  Enabled: true\n  Limit: 9223372036854775808\n", false, false, 0},
		{"validate failure", strings.Replace(valid, "Profile: local", "Profile: production", 1), false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			var c optionalConfig
			err := LoadWithOptional(file, &c)
			if (err == nil) != tc.accept {
				t.Fatalf("LoadWithOptional = %v, want accept=%t (config=%+v)", err, tc.accept, c)
			}
			if !tc.accept {
				return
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

func TestLoadSupportsGoZeroTagsAndRejectsUnicodeFoldMismatch(t *testing.T) {
	type taggedConfig struct {
		Name                 string
		MaxWorkers           int `json:",default=4,range=[1:16]"` //nolint:staticcheck // SA5008: go-zero conf tag options
		RequestTimeoutMillis int `json:",optional"`
	}
	file := filepath.Join(t.TempDir(), "tagged.yaml")
	if err := os.WriteFile(file, []byte("Name: demo\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded taggedConfig
	if err := Load(file, &loaded); err != nil {
		t.Fatalf("Load with default/range tags failed: %v", err)
	}
	if loaded.Name != "demo" || loaded.MaxWorkers != 4 || loaded.RequestTimeoutMillis != 0 {
		t.Fatalf("loaded = %+v, want Name=demo MaxWorkers=4 RequestTimeoutMillis=0", loaded)
	}
	for _, input := range []string{
		"Name: demo\nMaxWorker\u017f: 8\n",
		"Name: demo\nMaxWor\u212aers: 8\n",
		"Name: demo\nRequestTimeoutMilli\u017f: 500\n",
	} {
		if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		var folded taggedConfig
		if err := Load(file, &folded); err == nil {
			t.Fatalf("Load accepted Unicode case-folded key %q: %+v", input, folded)
		}
		if err := LoadWithOptional(file, &folded); err == nil {
			t.Fatalf("LoadWithOptional accepted Unicode case-folded key %q: %+v", input, folded)
		}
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

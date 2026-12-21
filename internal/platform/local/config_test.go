package local

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type ownerConfig struct {
	Config
	Peer    Peer
	Display struct{ Prefix string }
}

func (c ownerConfig) Validate() error { return c.Peer.Validate(c.Config) }

func TestServerConfig(t *testing.T) {
	const valid = `Profile: local
ListenOn: 127.0.0.1:8080
TimeoutMillis: 1000
MaxConcurrent: 32
MaxBytes: 512
Peer:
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
		{"extra", valid + "MaxBytez: 256\n", true},
		{"case", strings.Replace(valid, "MaxBytes", "maxbytes", 1), true},
		{"missing", strings.Replace(valid, "MaxBytes", "MaxBytez", 1), false},
		{"duplicate", valid + "MaxBytes: 256\n", false},
		{"duplicate case", valid + "maxbytes: 256\n", false},
		{"nested duplicate", valid + "  Prefix: private\n", false},
		{"ambiguous peer", strings.Replace(valid, "  Target:", "  target: 127.0.0.1:8083\n  Target:", 1), false},
		{"second", valid + "---\nMaxBytes: 256\n", false},
		{"self", strings.Replace(valid, "8081", "8080", 1), false},
		{"address", strings.Replace(valid, "127.0.0.1", "0.0.0.0", 1), false},
	} {
		if err := os.WriteFile(file, []byte(tc.input), 0600); err != nil {
			t.Fatal(err)
		}
		var c ownerConfig
		err := Load(file, &c)
		if (err == nil) != tc.accept || err == nil && (c.MaxBytes != 512 || c.Display.Prefix != "public") {
			t.Errorf("%s: config=%+v err=%v", tc.name, c, err)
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

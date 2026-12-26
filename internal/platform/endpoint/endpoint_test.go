package endpoint

import (
	"net/netip"
	"net/url"
	"strings"
	"testing"
)

func TestParsePort(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want uint16
	}{
		{"1", 1},
		{"443", 443},
		{"65535", 65535},
		{"", 0},
		{"0", 0},
		{"0443", 0},
		{"+443", 0},
		{" 443", 0},
		{"65536", 0},
	} {
		port, ok := ParsePort(tc.raw)
		if port != tc.want || ok != (tc.want != 0) {
			t.Errorf("ParsePort(%q) = (%d, %t), want (%d, %t)", tc.raw, port, ok, tc.want, tc.want != 0)
		}
	}
}

func TestTarget(t *testing.T) {
	for _, tc := range []struct {
		address, host string
		port          uint16
	}{
		{"127.0.0.1:1", "127.0.0.1", 1},
		{"[2001:db8::1]:65535", "2001:db8::1", 65535},
		{"postgres:5432", "postgres", 5432},
		{"peer-2.internal:8443", "peer-2.internal", 8443},
	} {
		host, port, err := Target(tc.address)
		if err != nil || host != tc.host || port != tc.port {
			t.Errorf("%s: got %s, %d, %v", tc.address, host, port, err)
		}
	}
	for _, address := range []string{
		"", ":8080", "db", "db:0", "db:65536", "db:08080", "db:http", "db: 80",
		"0.0.0.0:80", "[::]:80", "[::ffff:0.0.0.0]:80", "[::1%lo0]:80", "::1:80",
		"127.0.0.1:080", "127.1:80", "127.00.0.1:80", "300.0.0.1:80", "0:80",
		"db:80?sslmode=disable", "https://db:80", "user@db:80", "db,other:80",
		" db:80", "db.:80", "db..internal:80", "*.test:80", "db-:80", "[db]:80", "DB.internal:80",
		strings.Repeat("x", 64) + ":80", strings.Repeat("db.", 84) + "internal:80",
	} {
		if _, _, err := Target(address); err == nil {
			t.Errorf("accepted %q", address)
		}
	}
}

func TestSameTarget(t *testing.T) {
	if SameTarget(netip.AddrPort{}, "", 0) {
		t.Error("zero AddrPort matched empty target")
	}
	if SameTarget(netip.AddrPort{}, "localhost", 0) {
		t.Error("zero AddrPort matched localhost")
	}
	for _, tc := range []struct {
		listen string
		host   string
		port   uint16
		want   bool
	}{
		{"127.0.0.1:443", "127.0.0.1", 443, true},
		{"127.0.0.1:443", "127.0.0.1", 8443, false},
		{"127.0.0.1:443", "localhost", 443, true},
		{"127.0.0.1:443", "localhost", 8443, false},
		{"127.0.0.1:443", "::1", 443, false},
		{"[::1]:443", "::1", 443, true},
		{"[::1]:443", "localhost", 443, true},
		{"[::1]:443", "127.0.0.1", 443, false},
		{"0.0.0.0:443", "127.0.0.1", 443, true},
		{"0.0.0.0:443", "::1", 443, true},
		{"0.0.0.0:443", "localhost", 443, true},
		{"0.0.0.0:443", "127.0.0.1", 8443, false},
		{"0.0.0.0:443", "10.0.0.2", 443, false},
		{"0.0.0.0:443", "peer.internal", 443, false},
		{"[::]:443", "127.0.0.1", 443, true},
		{"[::]:443", "::1", 443, true},
		{"[::]:443", "localhost", 443, true},
		{"[::]:443", "2001:db8::1", 443, false},
		{"[::]:443", "peer.internal", 443, false},
		{"10.0.0.1:443", "10.0.0.1", 443, true},
		{"10.0.0.1:443", "10.0.0.2", 443, false},
		{"10.0.0.1:443", "localhost", 443, false},
		{"10.0.0.1:443", "127.0.0.1", 443, false},
		{"[2001:db8::1]:443", "2001:db8::1", 443, true},
		{"[2001:db8::1]:443", "localhost", 443, false},
	} {
		listen, err := Listener(tc.listen)
		if err != nil {
			t.Fatalf("Listener(%q): %v", tc.listen, err)
		}
		if got := SameTarget(listen, tc.host, tc.port); got != tc.want {
			t.Errorf("SameTarget(%s, %q, %d) = %t, want %t", tc.listen, tc.host, tc.port, got, tc.want)
		}
	}
}

func TestURLHost(t *testing.T) {
	if URLHost(nil) {
		t.Error("URLHost(nil) = true, want false")
	}
	for _, raw := range []string{
		"https://127.0.0.1/path",
		"https://192.0.2.10:8443/path",
		"https://[::1]/path",
		"https://[2001:db8::1]:8443/path",
		"https://localhost/path",
		"https://auth.example.test/tenant/demo",
		"https://peer-2.internal:8443/path",
	} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		if !URLHost(u) {
			t.Errorf("URLHost(%q) = false, want true", raw)
		}
	}
	for _, u := range []*url.URL{
		{Scheme: "https", Host: ""},
		{Scheme: "https", Host: "[0:0::1]"},
		{Scheme: "https", Host: "[2001:0db8::1]"},
		{Scheme: "https", Host: "0.0.0.0"},
		{Scheme: "https", Host: "[::]"},
		{Scheme: "https", Host: "[::ffff:127.0.0.1]"},
		{Scheme: "https", Host: "224.0.0.1"},
		{Scheme: "https", Host: "[ff02::1]"},
		{Scheme: "https", Host: "[::1%lo0]"},
		{Scheme: "https", Host: "[127.0.0.1]"},
		{Scheme: "https", Host: "::1"},
		{Scheme: "https", Host: "[::1]garbage"},
		{Scheme: "https", Host: "example.test:"},
		{Scheme: "https", Host: "[example.test]"},
		{Scheme: "https", Host: "example.test:0"},
		{Scheme: "https", Host: "example.test:0443"},
		{Scheme: "https", Host: "example.test:65536"},
		{Scheme: "https", Host: "127.00.0.1"},
		{Scheme: "https", Host: "bad_host"},
		{Scheme: "https", Host: "example.test."},
		{Scheme: "https", Host: "Example.test"},
	} {
		if URLHost(u) {
			t.Errorf("URLHost(%q) = true, want false", u.Host)
		}
	}
}

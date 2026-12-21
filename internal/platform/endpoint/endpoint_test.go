package endpoint

import (
	"strings"
	"testing"
)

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

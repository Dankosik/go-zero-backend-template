package httpapi_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/httpapi"
	"example.com/backend/internal/platform/runtime"
)

func TestMainValidatesBeforeMount(t *testing.T) {
	if file := os.Getenv("HTTPAPI_TEST_CONFIG"); file != "" {
		os.Args = []string{"counter"}
		mount := func(mux *http.ServeMux, cfg local.Config) {
			mux.HandleFunc("GET /count", func(http.ResponseWriter, *http.Request) {})
			if _, err := fmt.Fprintln(os.Stdout, "mounted", cfg.Profile, cfg.TimeoutMillis, cfg.MaxBytes, cfg.MaxConcurrent); err != nil {
				t.Fatal(err)
			}
		}
		if os.Getenv("HTTPAPI_TEST_NO_MOUNT") == "true" {
			mount = nil
		}
		httpapi.Main("counter", file, mount)
		return
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	const refused = "counter failed to start or close, check configuration and local ports\n"
	for _, tc := range []struct {
		name    string
		profile string
		noMount bool
		want    string
	}{
		{"configured", "local", false, "mounted local 750 1024 3\ncounter listen_failed\n"},
		{"invalidProfile", "private-canary", false, refused},
		{"missingMount", "local", true, refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "counter.yaml")
			cfg := fmt.Sprintf("Profile: %s\nListenOn: %s\nTimeoutMillis: 750\nMaxBytes: 1024\nMaxConcurrent: 3\n", tc.profile, listener.Addr())
			if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainValidatesBeforeMount$")
			cmd.Env = append(os.Environ(), "HTTPAPI_TEST_CONFIG="+file, fmt.Sprintf("HTTPAPI_TEST_NO_MOUNT=%t", tc.noMount))
			output, err := cmd.CombinedOutput()
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || string(output) != tc.want {
				t.Fatalf("got %v %q, want exit 1 and %q", err, output, tc.want)
			}
		})
	}
}

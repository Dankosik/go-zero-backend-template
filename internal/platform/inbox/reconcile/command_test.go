package reconcile_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/inbox/reconcile"
)

func TestRunCommandValidationAndCheckAccess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFile := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	validFile := writeFile("valid.yaml", "LogicalConsumer: c\nDurable: D\nGeneration: g1\n")

	cmd := reconcile.Command{Owner: "svc", Stream: "EVENTS", Filter: "events.v1"}
	for _, tc := range []struct {
		name string
		opts reconcile.RunOptions
	}{
		{"empty_file", reconcile.RunOptions{Window: time.Second}},
		{"negative_window", reconcile.RunOptions{ConfigFile: validFile, Window: -time.Second}},
		{"padded_consumer", reconcile.RunOptions{ConfigFile: writeFile("padded-consumer.yaml", "LogicalConsumer: \" c \"\nDurable: D\nGeneration: g1\n"), Window: time.Second}},
		{"blank_durable", reconcile.RunOptions{ConfigFile: writeFile("blank-durable.yaml", "LogicalConsumer: c\nDurable: \"   \"\nGeneration: g1\n"), Window: time.Second}},
		{"padded_generation", reconcile.RunOptions{ConfigFile: writeFile("padded-gen.yaml", "LogicalConsumer: c\nDurable: D\nGeneration: \" g1 \"\n"), Window: time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := reconcile.RunCommand(t.Context(), cmd, tc.opts); !errors.Is(err, reconcile.ErrSubscription) {
				t.Fatalf("RunCommand(%s) = %v, want ErrSubscription", tc.name, err)
			}
		})
	}
	if err := reconcile.CheckAccess(t.Context(), nil); !errors.Is(err, reconcile.ErrAccess) {
		t.Fatalf("CheckAccess(nil pool) = %v, want ErrAccess", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := reconcile.CheckAccess(canceled, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
	}
}

func TestExecuteSuppressesRawFlagErrors(t *testing.T) {
	t.Parallel()
	const marker = "private-flag-marker"
	validFile := filepath.Join(t.TempDir(), "reconcile.yaml")
	if err := os.WriteFile(validFile, []byte("LogicalConsumer: mail-worker\nDurable: mail-v1\nGeneration: gen-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := reconcile.Command{Owner: "svc", Stream: "EVENTS", Filter: "events.v1"}
	for _, args := range [][]string{
		{"-start=" + marker},
		{"-unknown=" + marker},
		{"extra-" + marker},
		{"-f", validFile, "-f", marker},
		{"-f", "   "},
		{"-f", validFile, "-init"},
		{"-f", validFile, "-start=1"},
	} {
		var stdout, stderr bytes.Buffer
		code := reconcile.Execute(t.Context(), args, &stdout, &stderr, cmd)
		if code != 1 {
			t.Fatalf("Execute(%v) = %d, want 1", args, code)
		}
		if stdout.Len() != 0 {
			t.Fatalf("Execute(%v) wrote stdout %q", args, stdout.String())
		}
		if strings.Contains(stderr.String(), marker) {
			t.Fatalf("Execute(%v) leaked marker to stderr: %q", args, stderr.String())
		}
		if strings.TrimSpace(stderr.String()) != "verify subscription, registration and processing grace" {
			t.Fatalf("Execute(%v) stderr = %q", args, stderr.String())
		}
	}
	var stdout, stderr bytes.Buffer
	if code := reconcile.Execute(t.Context(), []string{"-f", validFile}, &stdout, &stderr, cmd); code != 1 {
		t.Fatalf("Execute(-f validFile) = %d, want 1", code)
	}
	if strings.TrimSpace(stderr.String()) != "reconciliation incomplete, check dependencies and inspect coverage before retry" {
		t.Fatalf("Execute(-f validFile) stderr = %q, want config/dependency error past subscription validation", stderr.String())
	}
	var stderrNilStdout bytes.Buffer
	if code := reconcile.Execute(t.Context(), []string{"-f", "   "}, nil, &stderrNilStdout, cmd); code != 1 {
		t.Fatalf("Execute(nil stdout) = %d, want 1", code)
	}
}

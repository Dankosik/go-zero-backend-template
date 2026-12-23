package reconcile_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/inbox/reconcile"
)

func TestRunCommandValidationAndCheckAccessNil(t *testing.T) {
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
	paddedConsumer := writeFile("padded-consumer.yaml", "LogicalConsumer: \" c \"\nDurable: D\nGeneration: g1\n")
	blankDurable := writeFile("blank-durable.yaml", "LogicalConsumer: c\nDurable: \"   \"\nGeneration: g1\n")
	paddedDurable := writeFile("padded-durable.yaml", "LogicalConsumer: c\nDurable: \" D \"\nGeneration: g1\n")
	blankGen := writeFile("blank-gen.yaml", "LogicalConsumer: c\nDurable: D\nGeneration: \"   \"\n")
	paddedGen := writeFile("padded-gen.yaml", "LogicalConsumer: c\nDurable: D\nGeneration: \" g1 \"\n")

	cmd := reconcile.Command{Owner: "svc", Stream: "EVENTS", Filter: "events.v1"}
	for _, tc := range []struct {
		name string
		opts reconcile.RunOptions
	}{
		{"empty_file", reconcile.RunOptions{Window: time.Second}},
		{"negative_window", reconcile.RunOptions{ConfigFile: validFile, Window: -time.Second}},
		{"padded_consumer", reconcile.RunOptions{ConfigFile: paddedConsumer, Window: time.Second}},
		{"blank_durable", reconcile.RunOptions{ConfigFile: blankDurable, Window: time.Second}},
		{"padded_durable", reconcile.RunOptions{ConfigFile: paddedDurable, Window: time.Second}},
		{"blank_generation", reconcile.RunOptions{ConfigFile: blankGen, Window: time.Second}},
		{"padded_generation", reconcile.RunOptions{ConfigFile: paddedGen, Window: time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := reconcile.RunCommand(t.Context(), cmd, tc.opts); !errors.Is(err, reconcile.ErrSubscription) {
				t.Fatalf("RunCommand(%s) = %v, want ErrSubscription", tc.name, err)
			}
		})
	}
	if err := reconcile.CheckAccess(t.Context(), nil); !errors.Is(err, reconcile.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
	if err := cmd.CheckPool(t.Context(), nil); !errors.Is(err, reconcile.ErrAccess) {
		t.Fatalf("CheckPool(nil) = %v, want ErrAccess", err)
	}
	customErr := errors.New("custom_access_failed")
	customCmd := cmd
	customCmd.AccessError = customErr
	if err := customCmd.CheckPool(t.Context(), nil); !errors.Is(err, customErr) {
		t.Fatalf("CheckPool(nil) with AccessError = %v, want %v", err, customErr)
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
}

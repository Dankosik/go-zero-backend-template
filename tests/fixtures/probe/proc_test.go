package probe_test

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/tests/fixtures/probe"
)

func TestProcessHelperSubprocess(t *testing.T) {
	mode := os.Getenv("PROBE_PROC_HELPER_MODE")
	if mode == "" {
		return
	}
	switch mode {
	case "exit0":
		_, _ = os.Stdout.WriteString("out-line\n")
		_, _ = os.Stderr.WriteString("err-line\n")
		os.Exit(0)
	case "exit7":
		_, _ = os.Stderr.WriteString("fail-msg\n")
		os.Exit(7)
	case "term":
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM)
		_, _ = os.Stdout.WriteString("ready\n")
		<-sigCh
		_, _ = os.Stdout.WriteString("graceful\n")
		os.Exit(0)
	case "term_exit1":
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM)
		_, _ = os.Stdout.WriteString("ready\n")
		<-sigCh
		_, _ = os.Stderr.WriteString("drain_failed\n")
		os.Exit(1)
	case "ignore_term":
		signal.Ignore(syscall.SIGTERM)
		_, _ = os.Stdout.WriteString("ready\n")
		select {}
	default:
		os.Exit(2)
	}
}

func startHelperProcess(t *testing.T, mode string, waitDelay time.Duration) *probe.Process {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return probe.StartProcess(t, probe.ProcessConfig{
		Env:       append(os.Environ(), "PROBE_PROC_HELPER_MODE="+mode),
		WaitDelay: waitDelay,
	}, exe, "-test.run=^TestProcessHelperSubprocess$")
}

func awaitOutput(t *testing.T, p *probe.Process, substr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pending := errors.New("output not yet present")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if strings.Contains(p.Stdout(), substr) {
			return struct{}{}, nil
		}
		select {
		case <-p.Done():
			return struct{}{}, backoff.Permanent(errors.New("process exited early"))
		default:
			return struct{}{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %q: %v (stdout=%q stderr=%q)", substr, err, p.Stdout(), p.Stderr())
	}
}

func TestStartProcessLifecycleAndOutputs(t *testing.T) {
	t.Parallel()
	t.Run("exit_zero_and_streams", func(t *testing.T) {
		t.Parallel()
		p := startHelperProcess(t, "exit0", 0)
		if err := p.Wait(); err != nil {
			t.Fatalf("Wait = %v, want nil", err)
		}
		if err := p.Wait(); err != nil {
			t.Fatalf("second Wait = %v, want nil", err)
		}
		if code, ok := p.ExitCode(); !ok || code != 0 {
			t.Fatalf("ExitCode = (%d, %t), want (0, true)", code, ok)
		}
		if p.Stdout() != "out-line\n" || p.Stderr() != "err-line\n" {
			t.Fatalf("streams stdout=%q stderr=%q", p.Stdout(), p.Stderr())
		}
		if !strings.Contains(p.Output(), "out-line\n") || !strings.Contains(p.Output(), "err-line\n") {
			t.Fatalf("combined Output = %q", p.Output())
		}
	})

	t.Run("nonzero_exit_code", func(t *testing.T) {
		t.Parallel()
		p := startHelperProcess(t, "exit7", 0)
		if err := p.Wait(); err == nil {
			t.Fatal("expected non-zero exit error")
		}
		if code, ok := p.ExitCode(); !ok || code != 7 {
			t.Fatalf("ExitCode = (%d, %t), want (7, true)", code, ok)
		}
		if p.Stderr() != "fail-msg\n" || p.Stdout() != "" {
			t.Fatalf("streams stdout=%q stderr=%q", p.Stdout(), p.Stderr())
		}
	})

	t.Run("graceful_sigterm_stop", func(t *testing.T) {
		t.Parallel()
		p := startHelperProcess(t, "term", 2*time.Second)
		awaitOutput(t, p, "ready\n")
		if _, ok := p.ExitCode(); ok {
			t.Fatal("ExitCode reported exited while running")
		}
		if err := p.Stop(); err != nil {
			t.Fatalf("Stop = %v, want nil", err)
		}
		if code, ok := p.ExitCode(); !ok || code != 0 {
			t.Fatalf("ExitCode = (%d, %t), want (0, true)", code, ok)
		}
		if !strings.Contains(p.Stdout(), "graceful\n") {
			t.Fatalf("stdout = %q, want graceful", p.Stdout())
		}
	})

	t.Run("sigterm_nonzero_exit", func(t *testing.T) {
		t.Parallel()
		p := startHelperProcess(t, "term_exit1", 2*time.Second)
		awaitOutput(t, p, "ready\n")
		if err := p.Stop(); err == nil {
			t.Fatal("Stop = nil, want non-zero exit error")
		}
		if code, ok := p.ExitCode(); !ok || code != 1 {
			t.Fatalf("ExitCode = (%d, %t), want (1, true)", code, ok)
		}
		if p.Stderr() != "drain_failed\n" {
			t.Fatalf("stderr = %q, want drain_failed", p.Stderr())
		}
	})

	t.Run("wait_delay_kills_stubborn_process", func(t *testing.T) {
		t.Parallel()
		p := startHelperProcess(t, "ignore_term", 150*time.Millisecond)
		awaitOutput(t, p, "ready\n")
		started := time.Now()
		if err := p.Stop(); err == nil {
			t.Fatal("expected killed process Stop error")
		}
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Fatalf("Stop took %s, expected WaitDelay kill", elapsed)
		}
	})

	t.Run("cleanup_reaps_child", func(t *testing.T) {
		t.Parallel()
		var child *probe.Process
		t.Run("spawn", func(t *testing.T) {
			child = startHelperProcess(t, "term", 2*time.Second)
			awaitOutput(t, child, "ready\n")
		})
		select {
		case <-child.Done():
		default:
			t.Fatal("child process was not reaped by subtest cleanup")
		}
	})
}

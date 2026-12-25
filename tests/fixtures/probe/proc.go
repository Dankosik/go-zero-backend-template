package probe

import (
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

type ProcessConfig struct {
	Dir       string
	Env       []string
	WaitDelay time.Duration
	Stdin     io.Reader
	Stdout    io.Writer
	Stderr    io.Writer
}

type Process struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	stdout SyncBuffer
	stderr SyncBuffer
	output SyncBuffer
	done   chan struct{}
	err    error
}

func StartProcess(t testing.TB, cfg ProcessConfig, name string, args ...string) *Process {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = cfg.Dir
	if cfg.Env != nil {
		cmd.Env = cfg.Env
	}
	cmd.Stdin = cfg.Stdin
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	cmd.WaitDelay = cmp.Or(cfg.WaitDelay, 6*time.Second)

	p := &Process{
		cmd:    cmd,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	if cfg.Stdout != nil {
		cmd.Stdout = io.MultiWriter(cfg.Stdout, &p.stdout, &p.output)
	} else {
		cmd.Stdout = io.MultiWriter(&p.stdout, &p.output)
	}
	if cfg.Stderr != nil {
		cmd.Stderr = io.MultiWriter(cfg.Stderr, &p.stderr, &p.output)
	} else {
		cmd.Stderr = io.MultiWriter(&p.stderr, &p.output)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start %s: %v", name, err)
	}
	go func() {
		err := cmd.Wait()
		if errors.Is(err, context.Canceled) && cmd.ProcessState != nil && cmd.ProcessState.Success() {
			err = nil
		}
		p.err = err
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = p.Stop()
	})
	return p
}

func (p *Process) PID() int {
	return p.cmd.Process.Pid
}

func (p *Process) Done() <-chan struct{} {
	return p.done
}

func (p *Process) Wait() error {
	<-p.done
	return p.err
}

func (p *Process) WaitContext(ctx context.Context) error {
	select {
	case <-p.done:
		return p.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Process) Stop() error {
	p.cancel()
	return p.Wait()
}

func (p *Process) Signal(sig os.Signal) error {
	return p.cmd.Process.Signal(sig)
}

func (p *Process) Kill() error {
	return p.cmd.Process.Kill()
}

func (p *Process) ExitCode() (int, bool) {
	select {
	case <-p.done:
	default:
		return 0, false
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](p.err); ok {
		return exitErr.ExitCode(), true
	}
	if p.cmd.ProcessState != nil {
		return p.cmd.ProcessState.ExitCode(), true
	}
	return 0, false
}

func (p *Process) Stdout() string {
	return p.stdout.String()
}

func (p *Process) Stderr() string {
	return p.stderr.String()
}

func (p *Process) Output() string {
	return p.output.String()
}

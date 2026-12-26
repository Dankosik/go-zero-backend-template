//go:build integration

package broker

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/mtls"
)

const (
	Publisher            = "orders_pub"
	Subscriber           = "audit_sub"
	MailSubscriber       = "mail_sub"
	AuditObserver        = "audit_observer"
	Secondary            = "second_sub"
	Recovery             = "audit_recovery"
	Provisioner          = "js_provisioner"
	ProjectionPublisher  = "projection_pub"
	ProjectionSubscriber = "projection_sub"
	ProjectionRecovery   = "projection_recovery"
)

var repoRoot = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "go", "env", "GOMOD").Output()
	if err != nil {
		return "", err
	}
	return filepath.Dir(strings.TrimSpace(string(out))), nil
})

type Server struct {
	MonitorURL string
	dir        string
	address    string

	mu     sync.Mutex
	cmd    *exec.Cmd
	done   chan error
	paused bool
}

func Start(t testing.TB) *Server {
	t.Helper()
	return start(t, false)
}

func StartProjection(t testing.TB) *Server {
	t.Helper()
	return start(t, true)
}

func prepare(t testing.TB, projection bool) *Server {
	t.Helper()
	s := &Server{dir: t.TempDir()}
	if output, err := s.run(t, "nats-server", "--version"); err != nil || strings.TrimSpace(string(output)) != "nats-server: v2.15.4" {
		t.Fatalf("require nats-server v2.15.4 on PATH, run mise install --locked: %v", err)
	}
	root, err := repoRoot()
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "deploy", "nats", "testdata")
	if err := os.CopyFS(s.dir, os.DirFS(source)); err != nil {
		t.Fatal(err)
	}
	roles := []string{Publisher, Subscriber, MailSubscriber, Secondary, Recovery, Provisioner}
	if projection {
		roles = append(roles, ProjectionPublisher, ProjectionSubscriber, ProjectionRecovery, AuditObserver)
		if err := os.Rename(filepath.Join(s.dir, "publication-projection.conf"), filepath.Join(s.dir, "publication.conf")); err != nil {
			t.Fatal(err)
		}
	}
	if err := mtls.Write(s.dir, roles...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop(t) })
	return s
}

func StartInvitations(t testing.TB) *Server {
	t.Helper()
	s := prepare(t, false)
	names := strings.NewReplacer("orders.drafted.v1", "invitations.created.v1", "ORDERS", "INVITATIONS", "ORDER_DRAFTED", "INVITATION_CREATED")
	for _, file := range []string{"nats.conf", "publication.conf", "orders.json", "audit.json", "advisories.json"} {
		path := filepath.Join(s.dir, file)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := names.Replace(string(data))
		if err := os.WriteFile(path, []byte(updated), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s.Restart(t)
	c := s.openProvisioner(t)
	defer c.Conn.Close()
	s.createStream(t, c, "orders.json")
	const maxDeliveries = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.INVITATIONS."
	s.createStream(t, c, "advisories.json", maxDeliveries+"AUDIT_INVITATION_CREATED", maxDeliveries+"MAIL_INVITATION_CREATED")
	s.createConsumer(t, c, "INVITATIONS", "audit.json")
	s.createConsumer(t, c, "INVITATIONS", "mail.json")
	return s
}

func StartPayments(t testing.TB) *Server {
	t.Helper()
	s := prepare(t, false)
	names := strings.NewReplacer(
		"orders.drafted.v1", "payments.outcome.v1",
		"ORDERS", "PAYMENTS",
		"AUDIT_ORDER_DRAFTED", "INVENTORY_PAYMENT_OUTCOME",
	)
	for _, file := range []string{"nats.conf", "publication.conf", "orders.json", "audit.json", "advisories.json"} {
		path := filepath.Join(s.dir, file)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if file == "nats.conf" {
			data = append(data, "\nhttp: \"127.0.0.1:-1\"\n"...)
		}
		if err := os.WriteFile(path, []byte(names.Replace(string(data))), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s.Restart(t)
	c := s.openProvisioner(t)
	defer c.Conn.Close()
	s.createStream(t, c, "orders.json")
	s.createStream(t, c, "advisories.json")
	s.createConsumer(t, c, "PAYMENTS", "audit.json")
	return s
}

func start(t testing.TB, projection bool) *Server {
	t.Helper()
	s := prepare(t, projection)
	s.Restart(t)
	c := s.openProvisioner(t)
	defer c.Conn.Close()
	s.createStream(t, c, "orders.json")
	s.createStream(t, c, "advisories.json")
	s.createConsumer(t, c, "ORDERS", "audit.json")
	s.createConsumer(t, c, "ORDERS", "second.json")
	if projection {
		stream, err := c.JS.Stream(t.Context(), "ORDERS")
		if err != nil {
			t.Fatal(err)
		}
		cfg := stream.CachedInfo().Config
		cfg.Subjects = append(cfg.Subjects, "orders.amended.v1")
		if _, err := c.JS.UpdateStream(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
		s.createStream(t, c, "projections.json")
		s.createConsumer(t, c, "ORDERS", "projection.json")
	}
	return s
}

func (s *Server) Config(role string) jetstream.Config {
	return jetstream.Config{
		URL: s.address, CAFile: filepath.Join(s.dir, "ca.pem"),
		CertFile: filepath.Join(s.dir, role+".pem"), KeyFile: filepath.Join(s.dir, role+".key"),
		InboxPrefix: "_INBOX." + role,
	}
}

func (s *Server) run(t testing.TB, name string, args ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = s.dir
	cmd.Env = []string{"HOME=" + s.dir}
	return cmd.CombinedOutput()
}

func (s *Server) openProvisioner(t testing.TB) *jetstream.Client {
	t.Helper()
	c, err := jetstream.Open(t.Context(), s.Config(Provisioner))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var nanoDuration = json.WithUnmarshalers(json.UnmarshalFromFunc(func(dec *jsontext.Decoder, d *time.Duration) error {
	var n int64
	if err := json.UnmarshalDecode(dec, &n); err != nil {
		return err
	}
	*d = time.Duration(n)
	return nil
}))

func (s *Server) createStream(t testing.TB, c *jetstream.Client, file string, subjects ...string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(s.dir, file))
	if err != nil {
		t.Fatal(err)
	}
	var cfg natsjs.StreamConfig
	if err := json.Unmarshal(data, &cfg, nanoDuration); err != nil {
		t.Fatalf("parse stream config %s: %v", file, err)
	}
	if len(subjects) > 0 {
		cfg.Subjects = subjects
	}
	stream, err := c.JS.CreateStream(t.Context(), cfg)
	if err != nil {
		t.Fatalf("create stream %s: %v", file, err)
	}
	if len(subjects) > 0 && !slices.Equal(stream.CachedInfo().Config.Subjects, subjects) {
		t.Fatalf("stream %s has unexpected subjects %v", file, stream.CachedInfo().Config.Subjects)
	}
}

func (s *Server) createConsumer(t testing.TB, c *jetstream.Client, stream, file string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(s.dir, file))
	if err != nil {
		t.Fatal(err)
	}
	var cfg natsjs.ConsumerConfig
	if err := json.Unmarshal(data, &cfg, nanoDuration); err != nil {
		t.Fatalf("parse consumer config %s: %v", file, err)
	}
	if _, err := c.JS.CreateConsumer(t.Context(), stream, cfg); err != nil {
		t.Fatalf("create consumer %s/%s: %v", stream, file, err)
	}
}

func (s *Server) Restart(t testing.TB) {
	t.Helper()
	s.Stop(t)
	port := "-1"
	if s.address != "" {
		u, err := url.Parse(s.address)
		if err != nil {
			t.Fatal(err)
		}
		port = u.Port()
	}
	cmd := exec.Command("nats-server", "-c", "nats.conf", "--ports_file_dir", ".")
	cmd.Dir = s.dir
	cmd.Env = []string{"NATS_STORE=store", "NATS_PORT=" + port}
	stderrFile, err := os.CreateTemp(s.dir, "nats-stderr-*.log")
	if err != nil {
		t.Fatal(err)
	}
	stderrPath := stderrFile.Name()
	cmd.Stderr = stderrFile
	if err := cmd.Start(); err != nil {
		_ = stderrFile.Close()
		t.Fatal(err)
	}
	_ = stderrFile.Close()

	done := make(chan error, 1)
	s.mu.Lock()
	s.cmd = cmd
	s.done = done
	s.paused = false
	s.mu.Unlock()
	go func() { done <- cmd.Wait() }()

	path := filepath.Join(s.dir, fmt.Sprintf("nats-server_%d.ports", cmd.Process.Pid))
	type natsPorts struct {
		Nats       []string `json:"nats"`
		Monitoring []string `json:"monitoring"`
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("broker ports file not ready")
	var exited bool
	var exitErr error
	ports, err := backoff.Retry(ctx, func() (natsPorts, error) {
		var ports natsPorts
		if b, err := os.ReadFile(path); err == nil && json.Unmarshal(b, &ports) == nil && len(ports.Nats) == 1 {
			return ports, nil
		}
		select {
		case exitErr = <-done:
			exited = true
			return natsPorts{}, backoff.Permanent(errors.New("broker exited"))
		default:
			return natsPorts{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if exited {
		s.mu.Lock()
		s.cmd = nil
		s.done = nil
		s.paused = false
		s.mu.Unlock()
		stderrBytes, _ := os.ReadFile(stderrPath)
		t.Fatalf("broker startup: %v %s", exitErr, stderrBytes)
	}
	if err != nil {
		stderrBytes, _ := os.ReadFile(stderrPath)
		t.Fatalf("broker did not report a port: %v %s", err, stderrBytes)
	}
	s.address = ports.Nats[0]
	if len(ports.Monitoring) == 1 {
		s.MonitorURL = ports.Monitoring[0]
	}
}

func (s *Server) Pause(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	if s.cmd == nil || s.cmd.Process == nil {
		s.mu.Unlock()
		t.Fatal("broker is not running")
	}
	p := s.cmd.Process
	if err := p.Signal(syscall.SIGSTOP); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.paused = true
	s.mu.Unlock()
	t.Cleanup(func() {
		s.mu.Lock()
		resume := s.paused && s.cmd != nil && s.cmd.Process == p
		if resume {
			s.paused = false
		}
		s.mu.Unlock()
		if resume {
			if err := p.Signal(syscall.SIGCONT); err != nil {
				t.Error(err)
			}
		}
	})
}

func (s *Server) Stop(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	cmd := s.cmd
	done := s.done
	wasPaused := s.paused
	s.cmd = nil
	s.done = nil
	s.paused = false
	s.mu.Unlock()
	if cmd == nil {
		return
	}
	p := cmd.Process
	if wasPaused {
		if err := p.Signal(syscall.SIGCONT); err != nil {
			t.Error(err)
		}
	}
	if err := p.Signal(os.Interrupt); err != nil {
		t.Error(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		if err := p.Kill(); err != nil {
			t.Error(err)
		}
		t.Errorf("broker failed to stop: %v", <-done)
	}
}

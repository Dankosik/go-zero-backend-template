//go:build integration

package pgtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/probe"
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

type Cluster struct {
	Container string
	address   string
	root      string
	dir       string
	passwords map[string]string
	migrators map[string]string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func AwaitSQL(t *testing.T, db *pgx.Conn, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	AwaitSQLWhileRunning(t, db, nil, timeout, interval, query, args...)
}

func AwaitSQLWhileRunning(t *testing.T, db *pgx.Conn, proc *probe.Process, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(ctx, func() (bool, error) {
		if proc != nil {
			if code, exited := proc.ExitCode(); exited {
				return false, backoff.Permanent(fmt.Errorf("process %d exited early with code %d", proc.PID(), code))
			}
		}
		var ok bool
		if err := db.QueryRow(ctx, query, args...).Scan(&ok); err != nil {
			return false, backoff.Permanent(err)
		}
		if !ok {
			return false, pending
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %s: %v", query, err)
	}
}

func run(t *testing.T, dir string, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %s: %v", name, args[0], err)
	}
	return strings.TrimSpace(string(out))
}

func Start(t *testing.T) *Cluster {
	t.Helper()
	root, err := repoRoot()
	check(t, err)
	return StartFrom(t, root)
}

func StartFrom(t *testing.T, root string) *Cluster {
	t.Helper()
	if !strings.HasPrefix(run(t, "", "docker", "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"), "unix://") {
		t.Fatal("messaging verification requires a local Docker socket")
	}
	raw := probe.Password()
	c := &Cluster{
		root: root, dir: t.TempDir(),
		passwords: map[string]string{"postgres": string(raw)},
		migrators: make(map[string]string),
	}
	probe.IssueTLS(t, c.dir, "postgres")
	server := c.dir + "/postgres"
	check(t, os.WriteFile(server+"/password", raw, 0o644))
	hba := strings.Replace(probe.HostAuthentication, "127.0.0.0/8", "0.0.0.0/0", 1)
	check(t, os.WriteFile(server+"/pg_hba.conf", []byte(hba), 0o644))
	startup := strings.Replace(probe.PostgresStartup, "127.0.0.1,127.0.0.2", "0.0.0.0", 1)
	c.Container = run(t, "", "docker", "create", "--publish", "127.0.0.1::5432", "--user", "999:999",
		"--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only",
		"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--tmpfs", "/var/run/postgresql:rw,noexec,nosuid,uid=999,gid=999,mode=0700",
		"--mount", "type=bind,src="+server+",dst=/server,readonly", "-e", "POSTGRES_PASSWORD_FILE=/server/password",
		"--entrypoint", "bash", probe.PostgresImage, "-euc", startup)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Minute)
		defer cancel()
		if err := exec.CommandContext(ctx, "docker", "rm", "-fv", c.Container).Run(); err != nil {
			t.Errorf("remove messaging database: %v", err)
		}
	})
	run(t, "", "docker", "start", c.Container)
	c.address = run(t, "", "docker", "port", c.Container, "5432/tcp")
	addr, err := netip.ParseAddrPort(c.address)
	if err != nil || !addr.Addr().IsLoopback() {
		t.Fatal("expected a single loopback PostgreSQL port")
	}
	probe.WaitPostgres(t, c.Container)
	return c
}

func (c *Cluster) Stop(t *testing.T) {
	t.Helper()
	check(t, probe.StopPostgres(c.Container))
}

func (c *Cluster) Prepare(t *testing.T, owner, roles string) {
	t.Helper()
	sql, err := os.ReadFile(c.root + "/deploy/postgres.sql")
	check(t, err)
	probe.PSQL(t, c.Container, "postgres", string(sql), "-v", "owner="+owner, "-v", "roles="+roles)
	var grants strings.Builder
	for role := range strings.SplitSeq(roles+",migrator", ",") {
		login := owner + "_" + role
		pw := probe.Password()
		c.passwords[login] = string(pw)
		check(t, os.WriteFile(c.dir+"/"+login, pw, 0o600))
		fmt.Fprintf(&grants, "ALTER ROLE %s PASSWORD '%s'; GRANT CONNECT ON DATABASE %s TO %s;\n", login, pw, owner, login)
	}
	probe.PSQL(t, c.Container, "postgres", grants.String())
}

func (c *Cluster) Migration(t *testing.T, source, owner string) *exec.Cmd {
	t.Helper()
	source, err := filepath.Abs(source)
	check(t, err)
	path, ok := c.migrators[source]
	if !ok {
		path = fmt.Sprintf("%s/migrate-%d", c.dir, len(c.migrators))
		run(t, source, "go", "build", "-o", path, "./cmd/migrate")
		c.migrators[source] = path
	}
	cmd := exec.CommandContext(t.Context(), path)
	cmd.Dir = c.dir
	cfg := c.Config(owner + "_migrator")
	cmd.Env = []string{"DATA_ADDRESS=" + cfg.Address, "DATA_PASSWORD_FILE=" + cfg.PasswordFile, "DATA_CA_FILE=" + cfg.CAFile}
	return cmd
}

func (c *Cluster) Provision(t *testing.T, root, owner, roles string) {
	t.Helper()
	c.Prepare(t, owner, roles)
	out, err := c.Migration(t, root, owner).CombinedOutput()
	if bytes.Contains(out, []byte(probe.Marker)) {
		t.Fatal("credential in migration output")
	}
	if err != nil {
		t.Fatalf("migrate %s: %v: %s", owner, err, out)
	}
}

func (c *Cluster) Config(login string) postgres.Config {
	owner, _, _ := strings.Cut(login, "_")
	return postgres.Config{Address: c.address, Database: owner, User: login, PasswordFile: c.dir + "/" + login, CAFile: c.dir + "/postgres/ca.crt", MaxConns: 8}
}

func (c *Cluster) DSN(login string) string {
	return c.dsn(login, c.Config(login).Database)
}

func (c *Cluster) AdminDSN(owner string) string {
	return c.dsn("postgres", owner)
}

func (c *Cluster) dsn(login, owner string) string {
	u := url.URL{Scheme: "postgres", Host: c.address, Path: "/" + owner, User: url.UserPassword(login, c.passwords[login])}
	q := url.Values{"sslmode": {"verify-full"}, "sslrootcert": {c.Config(login).CAFile}, "sslcertmode": {"disable"}, "require_auth": {"scram-sha-256"}}
	u.RawQuery = q.Encode()
	return u.String()
}

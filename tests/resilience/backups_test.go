//go:build messaging

package resilience_test

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/fixtures/pgtest"
)

func dumpOwner(t *testing.T, db *pgtest.Cluster, owner string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dump, err := exec.CommandContext(ctx, "docker", "exec", db.Container, "pg_dump", "-U", "postgres", "-Fc", owner).Output()
	restoreCheck(t, err)
	return dump
}

func restoreOwner(t *testing.T, target *pgtest.Cluster, owner string, dump []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", target.Container, "pg_restore", "-U", "postgres", "-d", "postgres",
		"--clean", "--if-exists", "--create", "--exit-on-error")
	cmd.Stdin = bytes.NewReader(dump)
	if out, err := cmd.CombinedOutput(); err != nil {
		if ctx.Err() != nil {
			t.Fatalf("pg_restore %s: %v", owner, ctx.Err())
		}
		t.Fatalf("pg_restore %s: %v (%d bytes of output)", owner, err, len(out))
	}
	if out, err := target.Migration(t, messagingOwners, owner).CombinedOutput(); err != nil {
		t.Fatalf("restore verification failed for %s: %v (%d bytes of output)", owner, err, len(out))
	}
}

func requireFenced(t *testing.T, db *pgtest.Cluster, login string, reason string) {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), db.DSN(login))
	if conn != nil {
		_ = conn.Close(t.Context())
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != reason {
		t.Fatalf("%s not fenced by expected database policy %s", login, reason)
	}
}

func fenceSource(t *testing.T, source *pgtest.Cluster) {
	t.Helper()
	ctx := t.Context()
	sessions := map[string]*pgx.Conn{}
	for _, login := range []string{"orders_app", "orders_worker", "audit_worker"} {
		conn, err := pgx.Connect(ctx, source.DSN(login))
		restoreCheck(t, err)
		sessions[login] = conn
		defer conn.Close(ctx)
		_, err = conn.Exec(ctx, "BEGIN")
		restoreCheck(t, err)
	}
	probe.PSQL(t, source.Container, "postgres", `
        ALTER ROLE orders_app NOLOGIN;
        ALTER ROLE orders_worker NOLOGIN;
        ALTER ROLE audit_worker NOLOGIN;
        SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
        WHERE usename IN ('orders_app','orders_worker','audit_worker');`)
	for login, conn := range sessions {
		if _, err := conn.Exec(ctx, "COMMIT"); err == nil {
			t.Fatalf("stale transaction committed under %s", login)
		}
		requireFenced(t, source, login, "28000")
	}
}

func (b *isolatedBroker) backupCommand(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	flags := []string{"--no-context", "--server", b.nodes["node0"].url, "backup"}
	cmd := exec.CommandContext(ctx, "nats", append(flags, args...)...)
	cmd.Env = []string{"HOME=" + t.TempDir(), "NATS_TOKEN=" + b.token}
	if err := cmd.Run(); err != nil {
		t.Fatalf("nats backup %s: %v", args[0], err)
	}
}

func (b *isolatedBroker) backup(t *testing.T) string {
	t.Helper()
	dest := t.TempDir() + "/snapshot"
	b.backupCommand(t, "stream", "--no-progress", "--check", "--consumers", draftStream, dest)
	return dest
}

func restoreStream(t *testing.T, snapshot string, last, cursor uint64) (*isolatedBroker, js.Consumer) {
	t.Helper()
	b := startIsolatedBroker(t, 1)
	b.backupCommand(t, "restore", "stream", "--no-progress", snapshot)
	s, err := b.Stream(t.Context(), draftStream)
	restoreCheck(t, err)
	si := s.CachedInfo()
	c, err := s.Consumer(t.Context(), auditDurable)
	restoreCheck(t, err)
	ci := c.CachedInfo()
	if si.State.LastSeq != last || si.State.Msgs != last || si.Config.Storage != js.FileStorage || si.Config.Retention != js.LimitsPolicy ||
		si.Config.Discard != js.DiscardNew || ci.Config.FilterSubject != draftSubject || ci.Config.AckPolicy != js.AckExplicitPolicy ||
		ci.AckFloor.Stream != cursor || ci.NumPending != last-cursor || ci.NumAckPending != 0 {
		t.Fatal("restored history, policy or durable cursor differs from backup")
	}
	return b, c
}

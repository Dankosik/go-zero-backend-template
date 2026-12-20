//go:build data

package integration_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const pgImage = "postgres:18.7-bookworm@sha256:d010eedf02d9fddccef1645e12d6ea4154b2b412606e130bc2149740613fcbc0"

type lab struct {
	root, product, scratch, arch, network, pg, runtime, app string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	check(t, err)
	return b
}

func write(t *testing.T, name string, b []byte) {
	t.Helper()
	check(t, os.MkdirAll(filepath.Dir(name), 0755))
	check(t, os.WriteFile(name, b, 0644))
}

func run(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", args[0], args[1], err, stderr.Bytes())
	}
	return strings.TrimSpace(string(out))
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	return run(t, "", append([]string{"docker"}, args...)...)
}

func (l *lab) secrets(t *testing.T, c composition) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	check(t, err)
	crt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	var servers []string
	if c.Postgres {
		servers = append(servers, "postgres")
		for _, who := range []string{"postgres", "notes_app", "notes_migrator", "neighbor_app", "neighbor_migrator"} {
			password := []byte(rand.Text())
			write(t, l.scratch+"/probe/"+who, password)
			switch who {
			case "notes_app", "notes_migrator", "postgres":
				dir := l.scratch + "/" + who
				write(t, dir+"/password", password)
				if who != "postgres" {
					write(t, dir+"/ca.crt", crt)
				}
			}
		}
	} else {
		write(t, l.scratch+"/notes_app/ca.crt", crt)
	}
	write(t, l.scratch+"/probe/ca.crt", crt)
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	other, err := x509.CreateCertificate(rand.Reader, ca, ca, &otherKey.PublicKey, otherKey)
	check(t, err)
	write(t, l.scratch+"/probe/other.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: other}))
	if c.Cache {
		servers = append(servers, "valkey")
	}
	for i, server := range servers {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		check(t, err)
		cert := &x509.Certificate{SerialNumber: big.NewInt(2 + int64(i)), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter}
		signed, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
		check(t, err)
		private, err := x509.MarshalPKCS8PrivateKey(key)
		check(t, err)
		write(t, l.scratch+"/"+server+"/server.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}))
		write(t, l.scratch+"/"+server+"/server.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: signed}))
		write(t, l.scratch+"/"+server+"/ca.crt", crt)
	}
}

func bind(src, dst string) string {
	return "type=bind,src=" + src + ",dst=" + dst + ",readonly"
}

var idPattern = regexp.MustCompile("^[a-f0-9]{64}$")

func (l *lab) start(t *testing.T, uid, entry string, options []string, image string, args ...string) string {
	t.Helper()
	id := l.create(t, uid, entry, options, image, args...)
	docker(t, "start", id)
	return id
}

func (l *lab) create(t *testing.T, uid, entry string, options []string, image string, args ...string) string {
	t.Helper()
	network := "none"
	if l.network != "" {
		network = "container:" + l.network
	}
	create := []string{"create", "--network", network, "--user", uid, "--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only", "--entrypoint", entry}
	create = append(create, options...)
	create = append(create, image)
	id := docker(t, append(create, args...)...)
	if !idPattern.MatchString(id) {
		t.Fatal("missing container id")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := exec.CommandContext(ctx, "docker", "rm", "-fv", id).Run(); err != nil {
			t.Errorf("remove owned container %s: %v", id, err)
		}
	})
	var state struct {
		Config     struct{ User string }
		HostConfig struct {
			NetworkMode                                 string
			PortBindings                                map[string]any
			PublishAllPorts, Privileged, ReadonlyRootfs bool
		}
		Mounts []struct {
			Type, Source, Destination string
			RW                        bool
		}
	}
	check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .}}", id)), &state))
	hc := state.HostConfig
	if hc.NetworkMode != network || len(hc.PortBindings) > 0 || hc.PublishAllPorts || hc.Privileged || !hc.ReadonlyRootfs || state.Config.User != uid {
		t.Fatal("unexpected data namespace or privileges")
	}
	for _, m := range state.Mounts {
		if entry == "/case" && m.Type == "bind" && m.Destination == "/grant" && m.Source == l.scratch+"/notes_app/access" && m.RW {
			continue
		}
		if m.Type == "volume" && image == pgImage && m.Destination == "/var/lib/postgresql" {
			continue
		}
		if m.Type != "bind" || m.RW || !strings.HasPrefix(m.Source, l.scratch+"/") && !strings.HasPrefix(m.Source, l.product+"/") {
			t.Fatalf("unexpected mount at %s", m.Destination)
		}
	}
	return id
}

func waitOutput(ctx context.Context, id string) (string, []byte, error) {
	status, err := exec.CommandContext(ctx, "docker", "wait", id).Output()
	if err != nil {
		return "", nil, err
	}
	logs, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	return strings.TrimSpace(string(status)), logs, err
}

func expectExit(t *testing.T, id string, code int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	status, out, err := waitOutput(ctx, id)
	check(t, err)
	if status != fmt.Sprint(code) {
		info := "unspecified"
		if token := strings.TrimSpace(string(out)); migrationOutcome.MatchString(token) {
			info = token
		}
		t.Fatalf("expected exit %d, got %s (%s)", code, status, info)
	}
	return strings.TrimSpace(string(out))
}

func (l *lab) psql(t *testing.T, database, sql string, opts ...string) string {
	t.Helper()
	args := []string{"exec", "-i", l.pg, "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", database}
	cmd := exec.CommandContext(t.Context(), "docker", append(args, opts...)...)
	cmd.Stdin = strings.NewReader(sql + "\n")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("operator step failed in %s: %v", database, err)
	}
	return strings.TrimSpace(string(out))
}

func (l *lab) startPostgres(t *testing.T) {
	t.Helper()
	write(t, l.scratch+"/postgres/pg_hba.conf", []byte("local all postgres trust\nhostssl all all 127.0.0.0/8 scram-sha-256\n"))
	l.network = l.start(t, "65532:65532", "sleep", nil, pgImage, "infinity")
	l.pg = l.start(t, "999:999", "bash", []string{"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--tmpfs", "/var/run/postgresql:rw,noexec,nosuid,uid=999,gid=999,mode=0700",
		"--mount", bind(l.scratch+"/postgres", "/server"), "-e", "POSTGRES_PASSWORD_FILE=/server/password"}, pgImage,
		"-euc", `cp /server/server.key /tmp/key
chmod 0600 /tmp/key
exec docker-entrypoint.sh postgres -c listen_addresses=127.0.0.1,127.0.0.2 -c hba_file=/server/pg_hba.conf -c ssl=on -c ssl_cert_file=/server/server.crt -c ssl_key_file=/tmp/key -c shared_preload_libraries=pg_stat_statements -c log_min_error_statement=panic -c log_error_verbosity=terse`)
	l.waitPostgres(t)
	sql := string(read(t, l.product+"/deploy/postgres.sql"))
	for _, owner := range []string{"notes", "neighbor"} {
		l.psql(t, "postgres", sql, "-v", "owner="+owner)
		for _, role := range []string{owner + "_app", owner + "_migrator"} {
			password := read(t, l.scratch+"/probe/"+role)
			l.psql(t, "postgres", fmt.Sprintf("ALTER ROLE %s PASSWORD '%s';", role, password))
		}
	}
	l.psql(t, "postgres", "GRANT CONNECT ON DATABASE neighbor TO neighbor_app;")
}

func (l *lab) waitPostgres(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		if exec.CommandContext(t.Context(), "docker", "exec", l.pg, "pg_isready", "-U", "postgres", "-h", "127.0.0.1", "-q").Run() == nil {
			break
		}
		if time.Now().After(deadline) || docker(t, "inspect", "--format", "{{.State.Running}}", l.pg) != "true" {
			t.Fatal("PostgreSQL did not accept TCP connections")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if l.psql(t, "postgres", "SHOW server_version_num;") != "180007" {
		t.Fatal("expected PostgreSQL 18.7")
	}
	if l.psql(t, "postgres", "SELECT count(*)=1 AND bool_and(type='hostssl' AND auth_method='scram-sha-256') FROM pg_hba_file_rules WHERE type LIKE 'host%';") != "t" {
		t.Fatal("expected verified password authentication over TLS")
	}
}

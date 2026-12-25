package probe

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
)

const (
	PostgresImage      = "postgres:18.7-bookworm@sha256:d010eedf02d9fddccef1645e12d6ea4154b2b412606e130bc2149740613fcbc0"
	ValkeyImage        = "valkey/valkey:9.2.2-alpine@sha256:ae04a5023e8dcdcf6aee74542ca38e1e55769bad888e7b2fb99c232b6a63b21a"
	HostAuthentication = "local all postgres trust\nhostssl all all 127.0.0.0/8 scram-sha-256\n"
	PostgresStartup    = `cp /server/server.key /tmp/key
chmod 0600 /tmp/key
exec docker-entrypoint.sh postgres -c listen_addresses=127.0.0.1,127.0.0.2 -c hba_file=/server/pg_hba.conf -c ssl=on -c ssl_cert_file=/server/server.crt -c ssl_key_file=/tmp/key -c shared_preload_libraries=pg_stat_statements -c log_min_error_statement=panic -c log_error_verbosity=terse`
)

func IssueTLS(t *testing.T, root string, servers ...string) []byte {
	t.Helper()
	check := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(t *testing.T, path string, b []byte) {
		t.Helper()
		check(t, os.MkdirAll(filepath.Dir(path), 0o755))
		version := path + "." + rand.Text()
		check(t, os.WriteFile(version, b, 0o644))
		link := path + ".link." + rand.Text()
		check(t, os.Symlink(filepath.Base(version), link))
		if err := os.Rename(link, path); err != nil {
			_ = os.Remove(link)
			t.Fatal(err)
		}
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Disposable smoke authority"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	check(t, err)
	crt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	for i, server := range servers {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		check(t, err)
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(2 + int64(i)), Subject: pkix.Name{CommonName: server}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		}
		if server == "postgres" {
			cert.DNSNames = []string{"postgres.test"}
		}
		if server == "valkey" {
			cert.DNSNames = []string{"valkey.test"}
		}
		signed, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
		check(t, err)
		private, err := x509.MarshalPKCS8PrivateKey(key)
		check(t, err)
		write(t, root+"/"+server+"/server.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}))
		write(t, root+"/"+server+"/server.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: signed}))
		write(t, root+"/"+server+"/ca.crt", crt)
	}
	return crt
}

func Password() []byte {
	return []byte(Marker + "-" + rand.Text())
}

func DisplayACL(passwords map[string][]byte) string {
	var acl strings.Builder
	acl.WriteString("user default off\n")
	for _, owner := range slices.Sorted(maps.Keys(passwords)) {
		fmt.Fprintf(&acl, "user %s_display on #%x ~local:%s:display:* -@all +get +set +del\n", owner, sha256.Sum256(passwords[owner]), owner)
	}
	return acl.String()
}

func PSQL(t *testing.T, id, database, sql string, opts ...string) string {
	t.Helper()
	args := []string{"exec", "-i", id, "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", database}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append(args, opts...)...)
	cmd.Stdin = strings.NewReader(sql + "\n")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("operator step failed in %s: %v", database, err)
	}
	return strings.TrimSpace(string(out))
}

func StopPostgres(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, "docker", "stop", "--timeout", "45", id).Run(); err != nil {
		return fmt.Errorf("stop PostgreSQL: %w", err)
	}
	state, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}", id).Output()
	if err != nil || strings.TrimSpace(string(state)) != "exited 0 false" {
		return errors.New("PostgreSQL failed to finish a clean shutdown")
	}
	logs, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	if err != nil || bytes.Contains(logs, []byte(Marker)) {
		return errors.New("missing or sensitive PostgreSQL output")
	}
	return nil
}

func WaitPostgres(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	pending := errors.New("postgres not ready")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if exec.CommandContext(ctx, "docker", "exec", id, "pg_isready", "-U", "postgres", "-h", "127.0.0.1", "-q").Run() == nil {
			return struct{}{}, nil
		}
		state, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", id).Output()
		if err != nil || strings.TrimSpace(string(state)) != "true" {
			return struct{}{}, backoff.Permanent(errors.New("PostgreSQL did not accept TCP connections"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("PostgreSQL did not accept TCP connections")
	}
	if PSQL(t, id, "postgres", "SHOW server_version_num;") != "180007" {
		t.Fatal("expected PostgreSQL 18.7")
	}
	if PSQL(t, id, "postgres", "SELECT count(*)=1 AND bool_and(type='hostssl' AND auth_method='scram-sha-256') FROM pg_hba_file_rules WHERE type LIKE 'host%';") != "t" {
		t.Fatal("expected verified password authentication over TLS")
	}
}

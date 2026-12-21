//go:build messaging

package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestProtectedImage(t *testing.T) {
	t.Setenv("GOWORK", "off")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		check(err)
		return data
	}
	run := func(name string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), name, args...)
		cmd.Stderr = os.Stderr
		out, err := cmd.Output()
		check(err)
		return strings.TrimSpace(string(out))
	}
	cleanup := func(args ...string) {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := exec.CommandContext(ctx, "docker", args...).Run(); err != nil {
				t.Errorf("docker %v: %v", args, err)
			}
		})
	}

	const fixture = "../adoption/testdata/notes"
	pg := pgtest.Start(t)
	pg.Provision(t, fixture, "notes", "app")
	title, token, invalid := rand.Text(), rand.Text(), rand.Text()
	probe.PSQL(t, pg.Container, "notes", "INSERT INTO app.note(space_id, id, title) VALUES (1, 1, :'title');", "-v", "title="+title)

	arch := run("docker", "version", "--format", "{{.Server.Arch}}")
	bin, metadata := t.TempDir(), t.TempDir()+"/build.json"
	run("env", "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch, "go", "build", "-mod=readonly", "-trimpath",
		"-buildvcs=false", "-pgo=off", "-o", bin+"/protected", fixture+"/cmd/protected")
	base := run("awk", `$1=="FROM" && NF==2 {print $2}`, "../../build/Dockerfile")
	if !strings.Contains(base, "@sha256:") {
		t.Fatal("expected pinned runtime image")
	}
	name := "protected-" + strings.ToLower(rand.Text())
	run("docker", "buildx", "build", "--load", "--provenance=false", "--metadata-file", metadata,
		"--build-context", "runtime=docker-image://"+base, "--build-arg", "COMMAND=protected",
		"--file", "../adoption/testdata/messaging/Dockerfile", "--tag", name, bin)
	cleanup("image", "rm", name)
	var build struct {
		Digest string `json:"containerimage.digest"`
		Config string `json:"containerimage.config.digest"`
	}
	check(json.Unmarshal(read(metadata), &build))
	info := run("docker", "image", "inspect", "--format", "{{.Id}} {{.Os}}/{{.Architecture}} {{.Config.User}}", name)
	image, target, _ := strings.Cut(info, " ")
	if !strings.HasPrefix(build.Digest, "sha256:") || image != build.Config && image != build.Digest {
		t.Fatal("local image differs from the protected build")
	}
	if target != "linux/"+arch+" 65532:65532" {
		t.Fatal("expected a nonroot image on the Docker platform")
	}

	const config = `ListenOn: 0.0.0.0:8443
TimeoutMillis: 1000
MaxBytes: 4096
MaxConcurrent: 4
ShutdownWaitMillis: 4550
TLS:
  CertFile: /config/server.crt
  KeyFile: /config/server.key
TokenFile: /config/token
Postgres:
  Address: postgres.test:5432
  Database: notes
  User: notes_app
  PasswordFile: /config/password
  CAFile: /config/postgres.crt
  MaxConns: 4
`
	dir := t.TempDir()
	ca := probe.IssueTLS(t, dir, "api")
	app := pg.Config("notes_app")
	check(os.WriteFile(dir+"/api/postgres.crt", read(app.CAFile), 0644))
	check(os.WriteFile(dir+"/api/password", read(app.PasswordFile), 0644))
	check(os.WriteFile(dir+"/api/service.yaml", []byte(config), 0644))
	tokenFile := fmt.Sprintf(`{"token":%q,"expires":%d}`, token, time.Now().Add(time.Hour).Unix())
	check(os.WriteFile(dir+"/api/token", []byte(tokenFile), 0644))
	t.Logf("notes/cmd/protected linux/%s binary=sha256:%x image=%s local=%s yaml=sha256:%x",
		arch, sha256.Sum256(read(bin+"/protected")), build.Digest, image, sha256.Sum256([]byte(config)))

	run("docker", "network", "create", name)
	cleanup("network", "rm", name)
	run("docker", "network", "connect", "--alias", "postgres.test", name, pg.Container)
	cleanup("network", "disconnect", name, pg.Container)
	id := run("docker", "create", "--network", name, "--publish", "127.0.0.1::8443",
		"--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--mount", "type=bind,src="+dir+"/api,dst=/config,readonly", image)
	cleanup("rm", "-fv", id)
	run("docker", "start", id)
	addr, ok := strings.CutPrefix(run("docker", "port", id), "8443/tcp -> ")
	if endpoint, err := netip.ParseAddrPort(addr); !ok || err != nil || !endpoint.Addr().IsLoopback() {
		t.Fatal("expected only the HTTPS port on loopback")
	}
	checkProtectedHTTPS(t, addr, ca, token, invalid, title)
	if probe.PSQL(t, pg.Container, "notes", `SELECT count(*) > 0 AND bool_and(ssl)
		FROM pg_stat_activity JOIN pg_stat_ssl USING(pid) WHERE usename='notes_app'`) != "t" {
		t.Fatal("missing encrypted application session")
	}
	run("docker", "stop", "--timeout", "6", id)
	if run("docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}", id) != "exited 0 false" {
		t.Fatal("protected application failed to stop cleanly")
	}
	logs, err := exec.CommandContext(t.Context(), "docker", "logs", id).CombinedOutput()
	check(err)
	if !bytes.Contains(logs, []byte("http request")) || !bytes.Contains(logs, []byte("http_transport_error")) {
		t.Fatal("missing request or transport failure in application logs")
	}
	if regexp.MustCompile(`\b(\d+\.){3}\d+\b`).Match(logs) {
		t.Fatal("raw address in application output")
	}
	for _, value := range []string{token, invalid, title, probe.Marker, "/config/", "postgres.test", "PRIVATE KEY"} {
		if bytes.Contains(logs, []byte(value)) {
			t.Fatal("sensitive application output")
		}
	}
}

func checkProtectedHTTPS(t *testing.T, addr string, ca []byte, token, invalid, title string) {
	t.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture CA")
	}
	client := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}},
		Timeout:       2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	get := func(url, credential string, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		deadline := time.Now().Add(10 * time.Second)
		res, err := client.Do(req)
		for err != nil && req.URL.Path == "/livez" && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
			res, err = client.Do(req)
		}
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want || bytes.Contains(body, []byte(token)) || bytes.Contains(body, []byte(invalid)) ||
			want != 200 && bytes.Contains(body, []byte(title)) {
			t.Fatalf("GET %s %s: expected safe %d, got %d (%v)", req.URL.Scheme, req.URL.Path, want, res.StatusCode, err)
		}
		return body
	}
	url := "https://" + addr
	get(url+"/livez", "", 200)
	get(url+"/readyz", "", 200)
	const path = "/v1/note"
	var note struct {
		Title string `json:"title"`
	}
	if json.Unmarshal(get(url+path, token, 200), &note) != nil || note.Title != title {
		t.Fatal("authenticated response differs from the stored note")
	}
	get(url+path, "", 401)
	get(url+path, invalid, 401)
	get("http://"+addr+path, token, 400)
	legacy, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{RootCAs: roots, MaxVersion: tls.VersionTLS12})
	if err == nil {
		legacy.Close()
		t.Fatal("HTTPS negotiated TLS 1.2")
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{RootCAs: roots, ServerName: "wrong.test"})
	if conn != nil {
		conn.Close()
	}
	if _, ok := errors.AsType[x509.HostnameError](err); !ok {
		t.Fatalf("expected TLS hostname rejection, got %v", err)
	}
	get(url+"/readyz", "", 200)
	idle, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{
		RootCAs: roots, NextProtos: []string{"h2", "http/1.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idle.Close() })
	if protocol := idle.ConnectionState().NegotiatedProtocol; protocol != "http/1.1" {
		t.Fatalf("unexpected TLS application protocol %q before drain", protocol)
	}
}

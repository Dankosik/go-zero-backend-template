package rpctls_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/peer/rpctls"
)

type certSpec struct {
	name     string
	sans     []string
	eku      []x509.ExtKeyUsage
	keyUsage x509.KeyUsage
	isCA     bool
}

func writePKI(t *testing.T, now time.Time, specs ...certSpec) string {
	t.Helper()
	dir := t.TempDir()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		t.Fatal(err)
	}
	write("ca.pem", "CERTIFICATE", caDER)

	for i, spec := range specs {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		ku := spec.keyUsage
		if ku == 0 {
			ku = x509.KeyUsageDigitalSignature
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(int64(i) + 2),
			NotBefore:             now.Add(-time.Minute),
			NotAfter:              now.Add(time.Hour),
			DNSNames:              spec.sans,
			ExtKeyUsage:           spec.eku,
			KeyUsage:              ku,
			IsCA:                  spec.isCA,
			BasicConstraintsValid: spec.isCA,
		}
		parent := ca
		signer := caKey
		if spec.isCA {
			parent = tmpl
			signer = key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		write(spec.name+".pem", "CERTIFICATE", der)
		if !spec.isCA {
			keyDER, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			write(spec.name+".key", "PRIVATE KEY", keyDER)
		}
	}
	return dir
}

func standardPKI(t *testing.T, now time.Time) string {
	t.Helper()
	return writePKI(t, now,
		certSpec{name: "server", sans: []string{"server.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		certSpec{name: "quotes.test", sans: []string{"quotes.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		certSpec{name: "legacy", eku: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		certSpec{name: "ca-nosign", isCA: true, keyUsage: x509.KeyUsageDigitalSignature},
	)
}

func TestNormalizePeersAndMatchPeer(t *testing.T) {
	got, err := rpctls.NormalizePeers([]string{"probe.test", "portal.test"})
	if err != nil || !slices.Equal(got, []string{"portal.test", "probe.test"}) {
		t.Fatalf("NormalizePeers = (%v, %v), want sorted peers", got, err)
	}
	for _, invalid := range [][]string{nil, {}, {""}, {"*.test"}, {"PORTAL.TEST"}, {"a.test", "a.test"}} {
		if peers, err := rpctls.NormalizePeers(invalid); err == nil || peers != nil {
			t.Errorf("NormalizePeers(%v) = (%v, %v), want error", invalid, peers, err)
		}
	}

	allowed := []string{"portal.test", "probe.test"}
	stateWithSANs := func(version uint16, sans []string) tls.ConnectionState {
		return tls.ConnectionState{
			Version:        version,
			VerifiedChains: [][]*x509.Certificate{{&x509.Certificate{DNSNames: sans}}},
		}
	}
	for _, tc := range []struct {
		name  string
		state tls.ConnectionState
		want  string
		ok    bool
	}{
		{"tls12", stateWithSANs(tls.VersionTLS12, []string{"portal.test"}), "", false},
		{"no_chains", tls.ConnectionState{Version: tls.VersionTLS13}, "", false},
		{"single_with_extra", stateWithSANs(tls.VersionTLS13, []string{"extra.test", "portal.test"}), "portal.test", true},
		{"duplicate_same_san", stateWithSANs(tls.VersionTLS13, []string{"portal.test", "portal.test"}), "portal.test", true},
		{"ambiguous_two_allowed", stateWithSANs(tls.VersionTLS13, []string{"portal.test", "probe.test"}), "", false},
		{"unlisted", stateWithSANs(tls.VersionTLS13, []string{"other.test"}), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if id, ok := rpctls.MatchPeer(tc.state, allowed); id != tc.want || ok != tc.ok {
				t.Fatalf("MatchPeer = (%q, %t), want (%q, %t)", id, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestCredentialsValidationAndTrustBundle(t *testing.T) {
	now := time.Now()
	dir := standardPKI(t, now)
	files := func(name string) rpctls.TLS {
		return rpctls.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, name+".pem"),
			KeyFile:  filepath.Join(dir, name+".key"),
		}
	}

	if creds, err := files("server").Credentials([]string{"quotes.test"}, x509.ExtKeyUsageAny); err == nil || creds != nil {
		t.Fatalf("accepted invalid ExtKeyUsage: (%v, %v)", creds, err)
	}
	if creds, err := files("quotes.test").Credentials([]string{"a.test", "b.test"}, x509.ExtKeyUsageClientAuth); err == nil || creds != nil {
		t.Fatalf("client accepted multiple server names: (%v, %v)", creds, err)
	}

	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		shifted := standardPKI(t, now.Add(offset))
		for name, f := range map[string]rpctls.TLS{
			"shifted_ca":   {CAFile: filepath.Join(shifted, "ca.pem"), CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
			"shifted_leaf": {CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(shifted, "server.pem"), KeyFile: filepath.Join(shifted, "server.key")},
		} {
			if creds, err := f.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth); err == nil || creds != nil {
				t.Errorf("%s (%v) accepted", name, offset)
			}
		}
	}

	expiredDir := standardPKI(t, now.Add(-2*time.Hour))
	expiredCA, err := os.ReadFile(filepath.Join(expiredDir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	validCA, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	mixedCA := filepath.Join(dir, "mixed-ca.pem")
	if err := os.WriteFile(mixedCA, append(expiredCA, validCA...), 0o600); err != nil {
		t.Fatal(err)
	}
	mixed := files("server")
	mixed.CAFile = mixedCA
	if _, err := mixed.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth); err != nil {
		t.Fatalf("bundle with expired + current CA rejected: %v", err)
	}

	for _, role := range []string{"server", "quotes.test"} {
		wrongUsage := "server"
		usage := x509.ExtKeyUsageClientAuth
		if role == "server" {
			wrongUsage = "quotes.test"
			usage = x509.ExtKeyUsageServerAuth
		}
		if _, err := files(role).Credentials([]string{"peer.test"}, usage); err != nil {
			t.Fatalf("valid %s credentials rejected: %v", role, err)
		}
		for _, invalid := range []struct {
			name string
			edit func(*rpctls.TLS, *string)
		}{
			{"missingName", func(_ *rpctls.TLS, name *string) { *name = "" }},
			{"wildcard", func(_ *rpctls.TLS, name *string) { *name = "*.test" }},
			{"missingCA", func(f *rpctls.TLS, _ *string) { f.CAFile = filepath.Join(dir, "missing") }},
			{"invalidCA", func(f *rpctls.TLS, _ *string) { f.CAFile = f.KeyFile }},
			{"leafAsCA", func(f *rpctls.TLS, _ *string) { f.CAFile = f.CertFile }},
			{"caWithoutCertSign", func(f *rpctls.TLS, _ *string) { f.CAFile = filepath.Join(dir, "ca-nosign.pem") }},
			{"missingKey", func(f *rpctls.TLS, _ *string) { f.KeyFile = "" }},
			{"mismatch", func(f *rpctls.TLS, _ *string) { f.CertFile = f.CAFile }},
			{"missingSAN", func(f *rpctls.TLS, _ *string) { *f = files("legacy") }},
			{"wrongUsage", func(f *rpctls.TLS, _ *string) { *f = files(wrongUsage) }},
		} {
			t.Run(role+"/"+invalid.name, func(t *testing.T) {
				trust, peerName := files(role), "peer.test"
				invalid.edit(&trust, &peerName)
				if creds, err := trust.Credentials([]string{peerName}, usage); err == nil || creds != nil || strings.Contains(err.Error(), dir) {
					t.Errorf("expected safe refusal, got (%v, %v)", creds, err)
				}
			})
		}
	}

	t.Run("system_ca_even_if_file_exists", func(t *testing.T) {
		work := t.TempDir()
		if err := os.WriteFile(filepath.Join(work, "system"), validCA, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Chdir(work)
		f := files("server")
		f.CAFile = "system"
		if creds, err := f.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth); err == nil || creds != nil {
			t.Fatalf("Credentials accepted CAFile=system: creds=%v err=%v", creds, err)
		}
	})

	t.Run("leaf_sans", func(t *testing.T) {
		sanDir := writePKI(t, now,
			certSpec{name: "wildcard_only", sans: []string{"*.backend.internal"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
			certSpec{name: "uppercase_only", sans: []string{"SERVER.TEST"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
			certSpec{name: "mixed_canonical", sans: []string{"*.backend.internal", "server.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		)
		for _, tc := range []struct {
			name string
			ok   bool
		}{
			{"wildcard_only", false},
			{"uppercase_only", false},
			{"mixed_canonical", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := rpctls.TLS{
					CAFile:   filepath.Join(sanDir, "ca.pem"),
					CertFile: filepath.Join(sanDir, tc.name+".pem"),
					KeyFile:  filepath.Join(sanDir, tc.name+".key"),
				}
				creds, err := f.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
				if tc.ok != (err == nil && creds != nil) {
					t.Fatalf("%s: got (%v, %v), want ok=%t", tc.name, creds, err, tc.ok)
				}
			})
		}
	})
}

func TestCredentialsHandshakeEnforcesPeerAllowlist(t *testing.T) {
	dir := writePKI(t, time.Now(),
		certSpec{name: "server", sans: []string{"server.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		certSpec{name: "portal", sans: []string{"portal.test", "extra.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		certSpec{name: "both", sans: []string{"portal.test", "probe.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		certSpec{name: "other", sans: []string{"other.test"}, eku: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
	)
	tlsFiles := func(name string) rpctls.TLS {
		return rpctls.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, name+".pem"),
			KeyFile:  filepath.Join(dir, name+".key"),
		}
	}
	serverCreds, err := tlsFiles("server").Credentials([]string{"portal.test", "probe.test"}, x509.ExtKeyUsageServerAuth)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		client string
		wantOK bool
	}{
		{"portal", true},
		{"both", false},
		{"other", false},
	} {
		t.Run(tc.client, func(t *testing.T) {
			clientCreds, err := tlsFiles(tc.client).Credentials([]string{"server.test"}, x509.ExtKeyUsageClientAuth)
			if err != nil {
				t.Fatal(err)
			}
			lis, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			srvErrCh := make(chan error, 1)
			go func() {
				raw, err := lis.Accept()
				if err != nil {
					srvErrCh <- err
					return
				}
				_ = raw.SetDeadline(time.Now().Add(2 * time.Second))
				conn, _, err := serverCreds.ServerHandshake(raw)
				if conn != nil {
					_ = conn.Close()
				} else {
					_ = raw.Close()
				}
				srvErrCh <- err
			}()
			rawClient, err := net.DialTimeout("tcp4", lis.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			_ = rawClient.SetDeadline(time.Now().Add(2 * time.Second))
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			conn, _, cliErr := clientCreds.ClientHandshake(ctx, "server.test", rawClient)
			if conn != nil {
				var buf [1]byte
				_, _ = conn.Read(buf[:])
				_ = conn.Close()
			} else {
				_ = rawClient.Close()
			}
			srvErr := <-srvErrCh
			ok := cliErr == nil && srvErr == nil
			if ok != tc.wantOK {
				t.Fatalf("handshake(%s): client=%v server=%v, want ok=%t", tc.client, cliErr, srvErr, tc.wantOK)
			}
		})
	}
}

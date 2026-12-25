package rpctls_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpctls"
)

func standardPKI(t *testing.T, now time.Time) string {
	t.Helper()
	return peertest.WritePKI(t, now,
		peertest.CertSpec{Name: "server", SANs: []string{"server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		peertest.CertSpec{Name: "quotes.test", SANs: []string{"quotes.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "legacy", EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "ca-nosign", IsCA: true, KeyUsage: x509.KeyUsageDigitalSignature},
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
	files := func(name string) rpctls.TLS { return peertest.TLSFiles(dir, name) }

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
		sanDir := peertest.WritePKI(t, now,
			peertest.CertSpec{Name: "wildcard_only", SANs: []string{"*.backend.internal"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
			peertest.CertSpec{Name: "uppercase_only", SANs: []string{"SERVER.TEST"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
			peertest.CertSpec{Name: "mixed_canonical", SANs: []string{"*.backend.internal", "server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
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
				creds, err := peertest.TLSFiles(sanDir, tc.name).Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
				if tc.ok != (err == nil && creds != nil) {
					t.Fatalf("%s: got (%v, %v), want ok=%t", tc.name, creds, err, tc.ok)
				}
			})
		}
	})
}

func TestCredentialsHandshakeEnforcesPeerAllowlist(t *testing.T) {
	dir := peertest.WritePKI(t, time.Now(),
		peertest.CertSpec{Name: "server", SANs: []string{"server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		peertest.CertSpec{Name: "portal", SANs: []string{"portal.test", "extra.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "both", SANs: []string{"portal.test", "probe.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "other", SANs: []string{"other.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
	)
	serverCreds, err := peertest.TLSFiles(dir, "server").Credentials([]string{"portal.test", "probe.test"}, x509.ExtKeyUsageServerAuth)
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
			clientCreds, err := peertest.TLSFiles(dir, tc.client).Credentials([]string{"server.test"}, x509.ExtKeyUsageClientAuth)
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

package tlsroots_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/tlsroots"
)

func testCertPEM(t *testing.T, serial int64, isCA bool) (*x509.Certificate, []byte) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		IsCA:                  isCA,
		BasicConstraintsValid: isCA,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestLoadFileAcceptsRegularAndSymlinkPEMBundles(t *testing.T) {
	ca1, pem1 := testCertPEM(t, 1, true)
	ca2, pem2 := testCertPEM(t, 2, true)
	leaf, leafPEM := testCertPEM(t, 3, false)

	dir := t.TempDir()
	single := filepath.Join(dir, "ca 1.pem")
	if err := os.WriteFile(single, pem1, 0o600); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(dir, "bundle.pem")
	if err := os.WriteFile(bundle, append(bytes.Clone(pem1), pem2...), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "mounted.pem")
	if err := os.Symlink(single, link); err != nil {
		t.Fatal(err)
	}
	selfSigned := filepath.Join(dir, "leaf.pem")
	if err := os.WriteFile(selfSigned, leafPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	large := filepath.Join(dir, "large.pem")
	padded := append(bytes.Repeat([]byte("# comment\n"), 110000), pem2...)
	if err := os.WriteFile(large, append(bytes.Clone(pem1), padded...), 0o600); err != nil {
		t.Fatal(err)
	}

	wantSingle := x509.NewCertPool()
	wantSingle.AddCert(ca1)
	wantBundle := x509.NewCertPool()
	wantBundle.AddCert(ca1)
	wantBundle.AddCert(ca2)
	wantLeaf := x509.NewCertPool()
	wantLeaf.AddCert(leaf)

	for _, tc := range []struct {
		name string
		path string
		want *x509.CertPool
	}{
		{"single", single, wantSingle},
		{"bundle", bundle, wantBundle},
		{"symlink", link, wantSingle},
		{"self_signed", selfSigned, wantLeaf},
		{"long_bundle", large, wantBundle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tlsroots.LoadFile(tc.path)
			if err != nil {
				t.Fatalf("LoadFile(%s) = %v", tc.name, err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("LoadFile(%s) returned unexpected cert pool", tc.name)
			}
		})
	}
}

func TestLoadFileTreatsSystemAsAFileName(t *testing.T) {
	cert, certPEM := testCertPEM(t, 10, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	want := x509.NewCertPool()
	want.AddCert(cert)
	got, err := tlsroots.LoadFile("system")
	if err != nil || !got.Equal(want) {
		t.Fatalf("expected only the explicitly supplied certificate, got error %v", err)
	}
}

func TestLoadFileReportsBundleSizeLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oversized-ca.pem")
	if err := os.WriteFile(path, make([]byte, (4<<20)+1), 0o600); err != nil {
		t.Fatal(err)
	}
	pool, err := tlsroots.LoadFile(path)
	if pool != nil || !errors.Is(err, tlsroots.ErrRead) || !strings.Contains(err.Error(), "exceeds 4194304 bytes") || strings.Contains(err.Error(), path) {
		t.Fatalf("expected a redacted size limit and no pool, got %v and %v", pool, err)
	}
}

func TestLoadFileRejectsInvalidFilesWithoutDisclosure(t *testing.T) {
	const canary = "tlsrootsCanaryValue991"
	dir := t.TempDir()

	write := func(name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	dirLink := filepath.Join(dir, "dir_link_"+canary)
	if err := os.Symlink(dir, dirLink); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(dir, "dangling_"+canary)
	if err := os.Symlink(filepath.Join(dir, "absent_"+canary), dangling); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		path string
		want error
	}{
		{"empty_path", "", tlsroots.ErrInvalid},
		{"missing", filepath.Join(dir, "missing_"+canary), tlsroots.ErrRead},
		{"dangling_symlink", dangling, tlsroots.ErrRead},
		{"directory", dir, tlsroots.ErrNotRegular},
		{"symlink_to_dir", dirLink, tlsroots.ErrNotRegular},
		{"empty", write("empty_"+canary, nil), tlsroots.ErrInvalid},
		{"garbage", write("bad_"+canary, []byte("not pem "+canary)), tlsroots.ErrInvalid},
		{"private_key_pem", write("key_"+canary, keyPEM), tlsroots.ErrInvalid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := tlsroots.LoadFile(tc.path)
			if pool != nil || !errors.Is(err, tc.want) {
				t.Fatalf("LoadFile(%s) = (%v, %v), want (nil, %v)", tc.name, pool, err, tc.want)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("error disclosed path or content: %q", err.Error())
			}
		})
	}
}

func TestLoadSystemUsesHostPoolNotLocalFile(t *testing.T) {
	cert, certPEM := testCertPEM(t, 20, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	got, err := tlsroots.Load("system")
	if err != nil {
		t.Fatalf("Load(\"system\") error = %v", err)
	}
	if got == nil {
		t.Fatal("Load(\"system\") returned nil pool with nil error")
	}

	wantSystem, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(wantSystem) {
		t.Fatal("Load(\"system\") did not return the host system cert pool")
	}

	localOnly := x509.NewCertPool()
	localOnly.AddCert(cert)
	if got.Equal(localOnly) {
		t.Fatal("Load(\"system\") loaded local file named \"system\" instead of host pool")
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: got}); err == nil {
		t.Fatal("Load(\"system\") unexpectedly trusted local test CA")
	}
}

func TestLoadDelegatesNonSystemToLoadFile(t *testing.T) {
	const canary = "tlsrootsLoadCanary404"
	ca, caPEM := testCertPEM(t, 21, true)
	dir := t.TempDir()

	validPath := filepath.Join(dir, "valid.pem")
	if err := os.WriteFile(validPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	invalidPath := filepath.Join(dir, "invalid_"+canary+".pem")
	if err := os.WriteFile(invalidPath, []byte("not pem "+canary), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("valid_pem", func(t *testing.T) {
		want := x509.NewCertPool()
		want.AddCert(ca)
		got, err := tlsroots.Load(validPath)
		if err != nil {
			t.Fatalf("Load(valid) = %v", err)
		}
		if !got.Equal(want) {
			t.Fatal("Load(valid) returned unexpected cert pool")
		}
	})

	for _, tc := range []struct {
		name   string
		caFile string
		want   error
	}{
		{"empty_path", "", tlsroots.ErrInvalid},
		{"missing_file", filepath.Join(dir, "missing_"+canary+".pem"), tlsroots.ErrRead},
		{"directory", dir, tlsroots.ErrNotRegular},
		{"invalid_pem", invalidPath, tlsroots.ErrInvalid},
		{"uppercase_system_treated_as_path", "SYSTEM", tlsroots.ErrRead},
		{"padded_system_treated_as_path", " system ", tlsroots.ErrRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := tlsroots.Load(tc.caFile)
			if pool != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Load(%q) = (%v, %v), want (nil, %v)", tc.caFile, pool, err, tc.want)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("error disclosed path or content: %q", err.Error())
			}
		})
	}
}

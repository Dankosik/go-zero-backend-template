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
	const maxBundleBytes = 1 << 20
	padLen := maxBundleBytes - len(pem1)
	exactMaxBytes := make([]byte, 0, maxBundleBytes)
	exactMaxBytes = append(exactMaxBytes, bytes.Repeat([]byte("#"), padLen-1)...)
	exactMaxBytes = append(exactMaxBytes, '\n')
	exactMaxBytes = append(exactMaxBytes, pem1...)
	if len(exactMaxBytes) != maxBundleBytes {
		t.Fatalf("padded bundle length = %d, want %d", len(exactMaxBytes), maxBundleBytes)
	}
	exactMax := filepath.Join(dir, "exact_max.pem")
	if err := os.WriteFile(exactMax, exactMaxBytes, 0o600); err != nil {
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
		{"exact_max_size", exactMax, wantSingle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tlsroots.ValidPath(tc.path) {
				t.Fatalf("ValidPath(%q) = false, want true", tc.path)
			}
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

func TestLoadFileRejectsSystemKeywordEvenWhenFileExists(t *testing.T) {
	_, certPEM := testCertPEM(t, 10, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	if tlsroots.ValidPath("") || tlsroots.ValidPath("system") {
		t.Fatal("ValidPath accepted empty or system keyword")
	}
	for _, path := range []string{"", "system"} {
		if pool, err := tlsroots.LoadFile(path); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Fatalf("LoadFile(%q) = (%v, %v), want (nil, ErrInvalid)", path, pool, err)
		}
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

	_, certPEM := testCertPEM(t, 11, true)
	const maxBundleBytes = 1 << 20
	overByOne := append(append(bytes.Repeat([]byte("#"), maxBundleBytes-len(certPEM)), '\n'), certPEM...)
	if len(overByOne) != maxBundleBytes+1 {
		t.Fatalf("over-by-one length = %d, want %d", len(overByOne), maxBundleBytes+1)
	}

	cases := []struct {
		name string
		path string
		want error
	}{
		{"missing", filepath.Join(dir, "missing_"+canary), tlsroots.ErrRead},
		{"dangling_symlink", dangling, tlsroots.ErrRead},
		{"directory", dir, tlsroots.ErrNotRegular},
		{"symlink_to_dir", dirLink, tlsroots.ErrNotRegular},
		{"empty", write("empty_"+canary, nil), tlsroots.ErrInvalid},
		{"garbage", write("bad_"+canary, []byte("not pem "+canary)), tlsroots.ErrInvalid},
		{"private_key_pem", write("key_"+canary, keyPEM), tlsroots.ErrInvalid},
		{"oversized", write("big_"+canary, overByOne), tlsroots.ErrInvalid},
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

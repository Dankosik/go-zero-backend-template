package smtptest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/textproto"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type Mode int

const (
	STARTTLS Mode = iota
	ImplicitTLS
	PlaintextOnly
	CloseAfterAcceptance
)

type Server struct {
	Port     int
	CAFile   string
	rcptCode string
	mu       sync.Mutex
	received []string
	dropNext bool
	holdNext chan struct{}
}

func Start(t *testing.T, mode Mode, rcptCode string) *Server {
	t.Helper()
	cert, caPEM := generateLocalCert(t)
	caPath := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if mode == ImplicitTLS || mode == CloseAfterAcceptance {
		ln = tls.NewListener(ln, tlsCfg)
	}
	var workers sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		workers.Wait()
	})

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected addr %T", ln.Addr())
	}
	s := &Server{Port: tcpAddr.Port, CAFile: caPath, rcptCode: rcptCode}
	workers.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				stop := context.AfterFunc(t.Context(), func() { _ = conn.Close() })
				defer stop()
				s.serve(conn, mode, tlsCfg)
			})
		}
	})
	return s
}

func (s *Server) HoldNextReply() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holdNext = make(chan struct{})
	return s.holdNext
}

func (s *Server) DropNextReply() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropNext = true
}

func (s *Server) Messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.received)
}

func (s *Server) serve(conn net.Conn, mode Mode, tlsCfg *tls.Config) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	wire := textproto.NewConn(conn)
	if wire.PrintfLine("220 localhost ESMTP ready") != nil {
		return
	}
	for {
		line, err := wire.ReadLine()
		if err != nil {
			return
		}
		command, _, _ := strings.Cut(line, " ")
		reply := "250 OK"
		switch strings.ToUpper(command) {
		case "EHLO":
			reply = "250-localhost\r\n250 SIZE 1048576"
			if mode == STARTTLS {
				reply = "250-localhost\r\n250 STARTTLS"
			}
		case "STARTTLS":
			if mode != STARTTLS || wire.PrintfLine("220 Ready to start TLS") != nil {
				return
			}
			conn = tls.Server(conn, tlsCfg)
			wire = textproto.NewConn(conn)
			mode = ImplicitTLS
			continue
		case "RCPT":
			if s.rcptCode != "" {
				reply = s.rcptCode
			}
		case "DATA":
			if !s.receiveData(wire) || mode == CloseAfterAcceptance {
				return
			}
			continue
		case "QUIT":
			_ = wire.PrintfLine("221 Bye")
			return
		}
		if wire.PrintfLine("%s", reply) != nil {
			return
		}
	}
}

func (s *Server) receiveData(wire *textproto.Conn) bool {
	if wire.PrintfLine("354 End data with <CR><LF>.<CR><LF>") != nil {
		return false
	}
	body, err := wire.ReadDotBytes()
	if err != nil {
		return false
	}
	s.mu.Lock()
	s.received = append(s.received, string(body))
	drop, hold := s.dropNext, s.holdNext
	s.dropNext, s.holdNext = false, nil
	s.mu.Unlock()
	if hold != nil {
		close(hold)
		_, _ = wire.ReadLine()
		return false
	}
	return !drop && wire.PrintfLine("250 Queued") == nil
}

func generateLocalCert(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM
}

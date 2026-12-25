package mtls

import (
	"crypto/x509"
	"net"
	"strings"
	"time"

	"example.com/backend/internal/platform/peer/peertest"
)

func Write(dir string, roles ...string) error {
	return WriteServer(dir, "server.test", time.Now(), roles...)
}

func WriteServer(dir, serverName string, now time.Time, roles ...string) error {
	specs := make([]peertest.CertSpec, 0, len(roles)+1)
	specs = append(specs, peertest.CertSpec{
		Name:       "server",
		CommonName: "server",
		SANs:       []string{serverName},
		IPs:        []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		EKU:        []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	for _, role := range roles {
		var sans []string
		if strings.Contains(role, ".") {
			sans = []string{role}
		}
		specs = append(specs, peertest.CertSpec{
			Name:       role,
			CommonName: role,
			SANs:       sans,
			EKU:        []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
	}
	return peertest.WritePKIToDir(dir, now, specs...)
}

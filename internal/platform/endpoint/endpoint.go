package endpoint

import (
	"errors"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

var (
	label     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	numeric   = regexp.MustCompile(`^(0x[0-9a-f]+|[0-9]+)$`)
	errTarget = errors.New("require a DNS name or non-wildcard IP and nonzero port")
)

func Listener(address string) (netip.AddrPort, error) {
	ap, err := netip.ParseAddrPort(address)
	if err != nil || ap.Port() == 0 || ap.String() != address || ap.Addr().Zone() != "" ||
		ap.Addr().Is4In6() || ap.Addr().IsMulticast() {
		return netip.AddrPort{}, errors.New("require an explicit IP and nonzero port")
	}
	return ap, nil
}

// ParsePort accepts decimal ports from 1 to 65535 without leading zeros.
// It returns zero and false for an absent or invalid port.
func ParsePort(raw string) (uint16, bool) {
	n, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || n == 0 || raw[0] == '0' {
		return 0, false
	}
	return uint16(n), true
}

func Target(address string) (string, uint16, error) {
	if ap, err := Listener(address); err == nil && !ap.Addr().IsUnspecified() {
		return ap.Addr().String(), ap.Port(), nil
	}
	host, rawPort, _ := strings.Cut(address, ":")
	port, ok := ParsePort(rawPort)
	if !ok || !DNSName(host) {
		return "", 0, errTarget
	}
	return host, port, nil
}

func SameTarget(listen netip.AddrPort, host string, port uint16) bool {
	if !listen.IsValid() || port != listen.Port() {
		return false
	}
	addr := listen.Addr()
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip == addr || addr.IsUnspecified() && ip.IsLoopback()
	}
	return host == "localhost" && (addr.IsUnspecified() || addr.IsLoopback())
}

func DNSName(host string) bool {
	if len(host) > 253 {
		return false
	}
	labels := strings.Split(host, ".")
	for _, part := range labels {
		if !label.MatchString(part) {
			return false
		}
	}
	return !numeric.MatchString(labels[len(labels)-1])
}

func URLHost(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := u.Hostname()
	port := u.Port()
	wantHost := host
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.String() != host || ip.Zone() != "" || ip.IsUnspecified() || ip.Is4In6() || ip.IsMulticast() {
			return false
		}
		if ip.Is6() {
			wantHost = "[" + host + "]"
		}
	} else if !DNSName(host) {
		return false
	}
	if port != "" {
		wantHost += ":" + port
	}
	return u.Host == wantHost
}

package redis

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type Config struct {
	Address      string
	User         string
	PasswordFile string
	CAFile       string
	MaxConns     int
}

var (
	ErrConfig   = errors.New("redis_config")
	ownerName   = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")
	disableLogs = sync.OnceFunc(logging.Disable)
)

func NewClient(owner string, cfg Config) (*goredis.Client, error) {
	if !ownerName.MatchString(owner) || cfg.User != owner+"_display" || cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, ErrConfig
	}
	address, err := netip.ParseAddrPort(cfg.Address)
	if err != nil || !address.Addr().IsLoopback() || address.Addr().Zone() != "" || address.Port() == 0 || address.String() != cfg.Address {
		return nil, ErrConfig
	}
	roots := x509.NewCertPool()
	ca, err := readFile(cfg.CAFile)
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, ErrConfig
	}
	secret, err := readFile(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig
	}
	password := string(secret)
	if line, ok := strings.CutSuffix(password, "\n"); ok {
		password = strings.TrimSuffix(line, "\r")
	}
	if strings.TrimSpace(password) == "" || strings.ContainsAny(password, "\x00\r\n") {
		return nil, ErrConfig
	}

	disableLogs()
	return goredis.NewClient(&goredis.Options{
		Addr:     cfg.Address,
		Username: cfg.User,
		Password: password,
		TLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: address.Addr().String(),
			MinVersion: tls.VersionTLS12,
		},
		Protocol:                 3,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		MaxRetries:               -1,
		DialerRetries:            1,
		ContextTimeoutEnabled:    true,
		PoolSize:                 cfg.MaxConns,
		MaxActiveConns:           cfg.MaxConns,
		MaxConcurrentDials:       min(2, cfg.MaxConns),
		PipelinePoolSize:         -1,
		PoolTimeout:              15 * time.Millisecond,
		DialTimeout:              100 * time.Millisecond,
		ReadTimeout:              120 * time.Millisecond,
		WriteTimeout:             90 * time.Millisecond,
	}), nil
}

func readFile(name string) ([]byte, error) {
	info, err := os.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrConfig
	}
	return os.ReadFile(name)
}

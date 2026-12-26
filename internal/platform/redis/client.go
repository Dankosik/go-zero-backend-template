package redis

import (
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/redis/go-redis/v9/maintnotifications"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultPoolTimeout  = 15 * time.Millisecond
	defaultDialTimeout  = 100 * time.Millisecond
	defaultReadTimeout  = 120 * time.Millisecond
	defaultWriteTimeout = 90 * time.Millisecond
	maxTimeoutMillis    = math.MaxInt64 / int64(time.Millisecond)
)

type Config struct {
	Address            string `yaml:"Address"`
	User               string `yaml:"User"`
	PasswordFile       string `yaml:"PasswordFile"`
	CAFile             string `yaml:"CAFile"`
	MaxConns           int    `yaml:"MaxConns"`
	PoolTimeoutMillis  int64  `yaml:"PoolTimeoutMillis"`
	DialTimeoutMillis  int64  `yaml:"DialTimeoutMillis"`
	ReadTimeoutMillis  int64  `yaml:"ReadTimeoutMillis"`
	WriteTimeoutMillis int64  `yaml:"WriteTimeoutMillis"`
}

var (
	ErrConfig = errors.New("redis_config")
	roleName  = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
)

func timeoutOrDefault(ms int64, fallback time.Duration) (time.Duration, bool) {
	if ms == 0 {
		return fallback, true
	}
	if ms < 0 || ms > maxTimeoutMillis {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

func NewClient(cfg Config) (*goredis.Client, error) {
	if !roleName.MatchString(cfg.User) || cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, ErrConfig
	}
	poolTimeout, ok := timeoutOrDefault(cfg.PoolTimeoutMillis, defaultPoolTimeout)
	if !ok {
		return nil, fmt.Errorf("PoolTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	dialTimeout, ok := timeoutOrDefault(cfg.DialTimeoutMillis, defaultDialTimeout)
	if !ok {
		return nil, fmt.Errorf("DialTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	readTimeout, ok := timeoutOrDefault(cfg.ReadTimeoutMillis, defaultReadTimeout)
	if !ok {
		return nil, fmt.Errorf("ReadTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	writeTimeout, ok := timeoutOrDefault(cfg.WriteTimeoutMillis, defaultWriteTimeout)
	if !ok {
		return nil, fmt.Errorf("WriteTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, ErrConfig
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig
	}

	logging.Disable()
	return goredis.NewClient(&goredis.Options{
		Addr:     cfg.Address,
		Username: cfg.User,
		Password: password,
		TLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: host,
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
		PoolTimeout:              poolTimeout,
		DialTimeout:              dialTimeout,
		ReadTimeout:              readTimeout,
		WriteTimeout:             writeTimeout,
	}), nil
}

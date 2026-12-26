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
	userName  = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
)

func timeoutOrDefault(field string, ms int64, fallback time.Duration) (time.Duration, error) {
	if ms == 0 {
		return fallback, nil
	}
	if ms < 0 || ms > maxTimeoutMillis {
		return 0, fmt.Errorf("%s (milliseconds): %w", field, ErrConfig)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func NewClient(cfg Config) (*goredis.Client, error) {
	if !userName.MatchString(cfg.User) {
		return nil, fmt.Errorf("%w: User must match %s", ErrConfig, userName)
	}
	if cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, fmt.Errorf("%w: MaxConns must be between 1 and %d", ErrConfig, math.MaxInt32)
	}
	poolTimeout, err := timeoutOrDefault("PoolTimeoutMillis", cfg.PoolTimeoutMillis, defaultPoolTimeout)
	if err != nil {
		return nil, err
	}
	dialTimeout, err := timeoutOrDefault("DialTimeoutMillis", cfg.DialTimeoutMillis, defaultDialTimeout)
	if err != nil {
		return nil, err
	}
	readTimeout, err := timeoutOrDefault("ReadTimeoutMillis", cfg.ReadTimeoutMillis, defaultReadTimeout)
	if err != nil {
		return nil, err
	}
	writeTimeout, err := timeoutOrDefault("WriteTimeoutMillis", cfg.WriteTimeoutMillis, defaultWriteTimeout)
	if err != nil {
		return nil, err
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("%w: Address: %s", ErrConfig, err.Error())
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, fmt.Errorf("%w: CAFile: %s", ErrConfig, err.Error())
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, fmt.Errorf("%w: PasswordFile: %s", ErrConfig, err.Error())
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

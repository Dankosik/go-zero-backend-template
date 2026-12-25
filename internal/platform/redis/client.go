package redis

import (
	"crypto/tls"
	"errors"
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

type Config struct {
	Address      string `yaml:"Address"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile"`
	MaxConns     int    `yaml:"MaxConns"`
}

var (
	ErrConfig = errors.New("redis_config")
	ownerName = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")
)

func NewClient(owner string, cfg Config) (*goredis.Client, error) {
	if !ownerName.MatchString(owner) || cfg.User != owner+"_display" || cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, ErrConfig
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil || cfg.CAFile == "system" {
		return nil, ErrConfig
	}
	roots, err := tlsroots.LoadFile(cfg.CAFile)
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
		PoolTimeout:              15 * time.Millisecond,
		DialTimeout:              100 * time.Millisecond,
		ReadTimeout:              120 * time.Millisecond,
		WriteTimeout:             90 * time.Millisecond,
	}), nil
}

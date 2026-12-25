package notes

import (
	"context"
	"errors"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/redis/display"
	"example.com/backend/internal/platform/runtime"
)

type Config struct {
	local.Config    `yaml:",inline"`
	Postgres        *postgres.Config `yaml:"Postgres"`
	Cache           *redis.Config    `yaml:"Cache"`
	TrustedClock    bool             `yaml:"TrustedClock"`
	ImmutableSource bool             `yaml:"ImmutableSource"`
}

type ServiceContext struct {
	Config  Config
	Notes   Notes
	Actor   int64
	allowed func() bool
	Preview *Preview
	cache   *goredis.Client
}

func NewServiceContext(c Config, spaceID, actor int64, allowed func() bool) (*ServiceContext, error) {
	return newServiceContext(context.Background(), c, spaceID, actor, allowed, nil)
}

func newServiceContext(parent context.Context, c Config, spaceID, actor int64, allowed func() bool, draining func() bool) (*ServiceContext, error) {
	if allowed == nil {
		return nil, ErrPermission
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Cache == nil && c.TrustedClock {
		return nil, display.ErrConfig
	}
	if c.ImmutableSource {
		if c.Postgres != nil || c.Cache == nil {
			return nil, errors.New("immutable source requires cache only")
		}
	} else if c.Postgres == nil {
		return nil, postgres.ErrConfig
	}
	s := &ServiceContext{Config: c, Actor: actor, Notes: Notes{SpaceID: spaceID}, allowed: allowed}
	if c.Postgres != nil {
		ctx, cancel := context.WithTimeout(parent, 2*time.Second)
		defer cancel()
		pool, err := postgres.NewPool(ctx, "notes", *c.Postgres)
		if err != nil {
			return nil, err
		}
		s.Notes.DB = pool
		if err := s.Notes.Check(ctx); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	if c.Cache != nil {
		cache, err := redis.NewClient("notes", *c.Cache)
		if err != nil {
			return nil, errors.Join(err, s.Close())
		}
		s.cache = cache
	}
	preview, err := newPreviewWithDraining(s.Notes, s.cache, c.TrustedClock, draining)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.Preview = preview
	return s, nil
}

func (s *ServiceContext) Ready(parent context.Context) bool {
	if s == nil {
		return false
	}
	if s.Config.ImmutableSource {
		return true
	}
	ctx, cancel := context.WithTimeout(parent, 150*time.Millisecond)
	defer cancel()
	return s.Notes.Check(ctx) == nil
}

func (s *ServiceContext) Close() error {
	var err error
	if s.cache != nil {
		if err = s.cache.Close(); err != nil {
			slog.Error("notes shutdown", slog.String("phase", "cache_close_failed"))
		} else {
			slog.Info("notes shutdown", slog.String("phase", "cache_closed"))
		}
	}
	if s.Notes.DB != nil {
		s.Notes.DB.Close()
		slog.Info("notes shutdown", slog.String("phase", "postgres_closed"))
	}
	return err
}

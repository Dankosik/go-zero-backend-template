package notes

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/redis/display"
	"example.com/backend/internal/platform/runtime"

	goredis "github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/core/logx"
)

type Config struct {
	local.Config
	Postgres        *postgres.Config
	Cache           *redis.Config
	TrustedClock    bool
	ImmutableSource bool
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
		ctx, cancel := local.Startup(2 * time.Second)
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
	slots := 2
	if c.Postgres != nil && c.Postgres.MaxConns < 4 {
		slots = max(1, int(c.Postgres.MaxConns)/2)
	}
	preview, err := newPreview(s.Notes, s.cache, defaultDisplayPolicy(c.TrustedClock, slots))
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.Preview = preview
	return s, nil
}

func (s *ServiceContext) Ready(parent context.Context) bool {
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
			logx.Errorw("notes shutdown", logx.Field("phase", "cache_close_failed"))
		} else {
			logx.Infow("notes shutdown", logx.Field("phase", "cache_closed"))
		}
	}
	if s.Notes.DB != nil {
		s.Notes.DB.Close()
		logx.Infow("notes shutdown", logx.Field("phase", "postgres_closed"))
	}
	return err
}

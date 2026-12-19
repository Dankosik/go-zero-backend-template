package svc

import (
	"context"
	"time"

	"example.org/library/internal/platform/postgres"
	"example.org/library/services/notes/internal/config"
	"example.org/library/services/notes/internal/repository"
)

type ServiceContext struct {
	Config config.Config
	Notes  repository.Notes
	Actor  int64
}

func NewServiceContext(c config.Config, spaceID, actor int64) (*ServiceContext, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "notes", c.Postgres)
	if err != nil {
		return nil, err
	}
	s := &ServiceContext{Config: c, Actor: actor, Notes: repository.Notes{DB: pool, SpaceID: spaceID}}
	if err := s.Notes.Check(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *ServiceContext) Ready(parent context.Context) bool {
	ctx, cancel := context.WithTimeout(parent, 150*time.Millisecond)
	defer cancel()
	return s.Notes.Check(ctx) == nil
}

func (s *ServiceContext) Close() {
	s.Notes.DB.Close()
}

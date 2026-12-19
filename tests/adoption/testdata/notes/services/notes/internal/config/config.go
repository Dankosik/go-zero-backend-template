package config

import (
	"example.org/library/internal/platform/local"
	"example.org/library/internal/platform/postgres"
)

type Config struct {
	local.Config
	Postgres postgres.Config
}

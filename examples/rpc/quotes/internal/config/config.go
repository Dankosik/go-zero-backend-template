package config

import "example.com/backend/internal/platform/runtime"

type Config struct {
	local.Config
	Peers struct{ Rates local.Peer }
}

func (c Config) Validate() error {
	return c.Peers.Rates.Validate(c.Config)
}

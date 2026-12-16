package config

import "example.com/backend/internal/platform/local"

type Config struct {
	local.Config
	Peer local.Peer
}

func (c Config) Validate() error {
	return c.Peer.Validate(c.Config)
}

package config

import "example.com/backend/internal/platform/runtime"

type Config struct {
	local.Config `yaml:",inline"`
	Peers        struct {
		Rates local.Peer `yaml:"Rates"`
	} `yaml:"Peers"`
}

func (c Config) Validate() error {
	return c.Peers.Rates.Validate(c.Config)
}

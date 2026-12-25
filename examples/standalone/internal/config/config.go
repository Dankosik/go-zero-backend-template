package config

import "example.com/backend/internal/platform/runtime"

type Config struct {
	local.Config `yaml:",inline"`
}

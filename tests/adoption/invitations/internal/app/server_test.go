package app_test

import (
	"testing"

	"example.com/backend/internal/platform/local"
	"example.com/backend/tests/adoption/invitations/internal/app"
)

func TestServerRequiresEnoughTimeToWrite(t *testing.T) {
	c := app.Config{Server: local.Server{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 600, ShutdownWaitMillis: 5000}}
	if c.Validate() == nil {
		t.Fatal("configuration cannot leave time for a write")
	}
	c.TimeoutMillis = 2000
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.ShutdownWaitMillis = 4000
	if c.Validate() == nil {
		t.Fatal("drain cannot cover HTTPS setup and cleanup")
	}
}

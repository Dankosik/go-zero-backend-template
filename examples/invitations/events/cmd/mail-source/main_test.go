package main

import (
	"testing"

	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/runtime"
)

func TestSourceConfig(t *testing.T) {
	var c mailserver.Config
	if err := local.Load("source.yaml", &c); err != nil {
		t.Fatal(err)
	}
	if err := c.RPC.Server.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Postgres.Database != "invitations" || c.Postgres.User != "invitations_app" || len(c.RPC.AllowedPeers) != 1 || c.RPC.TLS.CAFile == "" {
		t.Fatalf("mail source config: database=%q role=%q peers=%d ca=%t", c.Postgres.Database, c.Postgres.User, len(c.RPC.AllowedPeers), c.RPC.TLS.CAFile != "")
	}
}

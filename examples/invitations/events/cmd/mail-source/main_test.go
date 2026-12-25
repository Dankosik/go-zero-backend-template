package main

import (
	"errors"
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

func TestParseConfigFlag(t *testing.T) {
	if got, err := parseConfigFlag(nil); err != nil || got != defaultConfigFile {
		t.Fatalf("parseConfigFlag(nil) = (%q, %v), want %q", got, err, defaultConfigFile)
	}
	if got, err := parseConfigFlag([]string{"-f", "source.yaml"}); err != nil || got != "source.yaml" {
		t.Fatalf("parseConfigFlag(-f source.yaml) = (%q, %v), want source.yaml", got, err)
	}
	for _, args := range [][]string{
		{"-f", ""},
		{"-f", "   "},
		{"-f", "a.yaml", "-f", "b.yaml"},
		{"-f", "source.yaml", "extra"},
		{"-unknown"},
	} {
		if _, err := parseConfigFlag(args); !errors.Is(err, errConfig) {
			t.Fatalf("parseConfigFlag(%v) = %v, want errConfig", args, err)
		}
	}
}

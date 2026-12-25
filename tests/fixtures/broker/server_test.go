//go:build integration

package broker_test

import (
	"testing"
	"time"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
)

func TestStopAndRestartAfterPause(t *testing.T) {
	t.Parallel()
	t.Run("stop_while_paused", func(t *testing.T) {
		t.Parallel()
		s := broker.Start(t)
		s.Pause(t)
		started := time.Now()
		s.Stop(t)
		if elapsed := time.Since(started); elapsed >= 4*time.Second {
			t.Fatalf("Stop after Pause took %s, expected prompt SIGCONT+SIGINT shutdown", elapsed)
		}
	})
	t.Run("restart_while_paused", func(t *testing.T) {
		t.Parallel()
		s := broker.Start(t)
		s.Pause(t)
		s.Restart(t)
		c, err := jetstream.Open(t.Context(), s.Config(broker.Provisioner))
		if err != nil {
			t.Fatalf("broker unavailable after Pause+Restart: %v", err)
		}
		t.Cleanup(c.Conn.Close)
		if _, err := c.JS.Stream(t.Context(), "ORDERS"); err != nil {
			t.Fatalf("ORDERS stream unavailable after Pause+Restart: %v", err)
		}
	})
}

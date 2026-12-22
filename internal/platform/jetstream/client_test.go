package jetstream

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

func TestConfigRequiresOneTLSAuthorityAndRoleInbox(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/material"
	if err := os.WriteFile(path, []byte("synthetic-secret-marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	good := Config{URL: "tls://localhost:4222", CAFile: path, CertFile: path, KeyFile: path, InboxPrefix: "_INBOX.example"}
	if !good.valid() {
		t.Fatal("valid fields rejected")
	}
	for _, bad := range []string{
		"nats://localhost:4222", "tls://u:synthetic-secret-marker@localhost:4222",
		"tls://localhost:0", "tls://localhost:65536", "tls://localhost:4222?x=y", "tls://localhost:4222,tls://other:4222",
	} {
		cfg := good
		cfg.URL = bad
		if _, err := Open(t.Context(), cfg); !errors.Is(err, ErrConfig) {
			t.Fatal("invalid address was accepted")
		}
	}
	for _, prefix := range []string{"", "_INBOX", "_INBOX.*", "_INBOX.other.>", "_INBOX.example\r\n"} {
		cfg := good
		cfg.InboxPrefix = prefix
		if _, err := Open(t.Context(), cfg); !errors.Is(err, ErrConfig) {
			t.Fatal("invalid reply prefix was accepted")
		}
	}
	if _, err := Open(t.Context(), good); !errors.Is(err, ErrUnavailable) {
		t.Fatal("invalid PEM must return a bounded error")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Open(cancelled, good); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestEffectivePullBudget(t *testing.T) {
	cfg := js.ConsumerConfig{
		MaxDeliver: 3, AckWait: time.Second, BackOff: []time.Duration{time.Second, 2 * time.Second},
		MaxRequestBatch: 1, MaxRequestMaxBytes: 131072, MaxRequestExpires: 5 * time.Second, MaxAckPending: 2,
	}
	if !validLimits(cfg, time.Second) || validLimits(cfg, time.Second+1) || validLimits(cfg, 0) {
		t.Fatal("attempt does not fit the acknowledgement window")
	}
	for _, batch := range []int{-1, 0, 1, 2} {
		cfg.MaxRequestBatch = batch
		if validLimits(cfg, time.Second) != (batch > 0) {
			t.Fatalf("unexpected admission for max_batch=%d", batch)
		}
	}
	cfg.MaxDeliver = 1
	if validLimits(cfg, time.Second) {
		t.Fatal("backoff exceeds delivery attempts")
	}
	cfg.MaxDeliver = 3
	cfg.BackOff[1] = time.Millisecond
	if validLimits(cfg, time.Second) {
		t.Fatal("later attempt could expire during processing")
	}
	cfg.BackOff[0] = time.Second / 2
	if validLimits(cfg, time.Millisecond) {
		t.Fatal("acknowledgement window and backoff disagree")
	}
}

func TestPublishRequiresStableIdentity(t *testing.T) {
	var c Client
	if _, err := c.Publish(t.Context(), "", nil); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted an empty stream")
	}
	msg := nats.NewMsg("sample.created.v1")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted missing IDs")
	}
	msg.Header.Set("ce-id", "a")
	msg.Header.Set(js.MsgIDHeader, "b")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted conflicting IDs")
	}
}

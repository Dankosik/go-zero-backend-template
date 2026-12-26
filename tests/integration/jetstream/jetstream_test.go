//go:build integration

package jetstream_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mtls"
)

const (
	stream  = "ORDERS"
	subject = "orders.drafted.v1"
	durable = "AUDIT_ORDER_DRAFTED"
)

func open(t *testing.T, s *broker.Server, role string) *jetstream.Client {
	t.Helper()
	c, err := jetstream.Open(t.Context(), s.Config(role))
	if err != nil {
		t.Fatal(role, err)
	}
	t.Cleanup(c.Conn.Close)
	return c
}

func failedOpen(t *testing.T, ctx context.Context, cfg jetstream.Config) error {
	t.Helper()
	c, err := jetstream.Open(ctx, cfg)
	if c != nil {
		if c.Conn != nil {
			t.Cleanup(c.Conn.Close)
		}
		t.Fatal("failed Open returned a non-nil client")
	}
	return err
}

func message(id string) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Header.Set(js.MsgIDHeader, id)
	msg.Header.Set("ce-id", id)
	msg.Data = []byte("fixture-" + id)
	return msg
}

func TestDeliveryAndReconnect(t *testing.T) {
	s := broker.Start(t)
	pub := open(t, s, broker.Publisher)
	sub := open(t, s, broker.Subscriber)
	second := open(t, s, broker.Secondary)
	ctx := t.Context()
	if _, err := pub.Publish(ctx, "WRONG", message("1")); !errors.Is(err, jetstream.ErrRejected) {
		t.Fatal("wrong stream", err)
	}
	for _, repeat := range []bool{false, true} {
		ack, err := pub.Publish(ctx, stream, message("1"))
		if err != nil || ack.Stream != stream || ack.Sequence != 1 || ack.Duplicate != repeat {
			t.Fatal("publish", ack, err)
		}
	}
	consumer, err := sub.Bind(ctx, jetstream.ConsumerSpec{Stream: stream, Durable: durable, Subject: subject, HandlerBudget: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	subscriber, err := second.Bind(ctx, jetstream.ConsumerSpec{Stream: stream, Durable: "SECOND_ORDER_DRAFTED", Subject: subject, HandlerBudget: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []js.Consumer{consumer, subscriber} {
		msg, err := c.Next(js.FetchMaxWait(time.Second))
		if err != nil || string(msg.Data()) != "fixture-1" {
			t.Fatal("pull", err)
		}
		if err := msg.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
		info, err := c.Info(ctx)
		if err != nil || info.AckFloor.Stream != 1 || info.NumAckPending != 0 {
			t.Fatal("ack progress", err)
		}
	}
	changed := pub.Conn.StatusChanged(nats.RECONNECTING, nats.CONNECTED)
	defer pub.Conn.RemoveStatusListener(changed)
	s.Stop(t)
	waitStatus(t, changed, nats.RECONNECTING)
	if _, err := pub.Publish(ctx, stream, message("offline")); !errors.Is(err, jetstream.ErrUnavailable) {
		t.Fatal("offline publish", err)
	}
	previous := s.Config(broker.Publisher)
	dir := filepath.Dir(previous.CAFile)
	for _, path := range []*string{&previous.CertFile, &previous.KeyFile} {
		if err := os.Rename(*path, *path+".old"); err != nil {
			t.Fatal(err)
		}
		*path += ".old"
	}
	if err := mtls.Write(dir, broker.Publisher, broker.Subscriber, broker.Secondary, broker.Recovery, broker.Provisioner); err != nil {
		t.Fatal(err)
	}
	s.Restart(t)
	waitStatus(t, changed, nats.CONNECTED)
	if err := failedOpen(t, ctx, previous); err == nil {
		t.Fatal("server accepted expired trust after rotation")
	}
	ack, err := pub.Publish(ctx, stream, message("2"))
	if err != nil || ack.Sequence != 2 {
		t.Fatal("reconnected", ack, err)
	}
	recovery := open(t, s, broker.Recovery)
	history, err := recovery.JS.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := history.Consumer(ctx, durable)
	if err != nil || reopened.CachedInfo().AckFloor.Stream != 1 {
		t.Fatal("lost durable progress", err)
	}
	first, err := history.GetMsg(ctx, 1)
	if err != nil || string(first.Data) != "fixture-1" {
		t.Fatal("retained history", err)
	}
	time.Sleep(time.Until(first.Time.Add(history.CachedInfo().Config.Duplicates)))
	repeat, err := pub.Publish(ctx, stream, message("1"))
	if err != nil || repeat.Sequence != 3 || repeat.Duplicate {
		t.Fatal("repeat outside duplicate window", repeat, err)
	}
}

func waitStatus(t *testing.T, changes <-chan nats.Status, want nats.Status) {
	t.Helper()
	select {
	case status := <-changes:
		if status != want {
			t.Fatalf("got %s, want %s", status, want)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("connection never became", want)
	}
}

func TestScopedIdentities(t *testing.T) {
	s := broker.StartProjection(t)
	ctx := t.Context()
	cfg := s.Config(broker.Publisher)
	cfg.InboxPrefix = s.Config(broker.Subscriber).InboxPrefix
	if err := failedOpen(t, ctx, cfg); err == nil {
		t.Fatal("foreign reply prefix accepted")
	}
	dir := t.TempDir()
	if err := mtls.Write(dir, broker.Publisher); err != nil {
		t.Fatal(err)
	}
	unknown := s.Config(broker.Publisher)
	unknown.CertFile, unknown.KeyFile = dir+"/orders_pub.pem", dir+"/orders_pub.key"
	wrongCA := s.Config(broker.Publisher)
	wrongCA.CAFile = dir + "/ca.pem"
	wrongName := s.Config(broker.Publisher)
	wrongName.URL = strings.Replace(wrongName.URL, "127.0.0.1", "localhost", 1)
	for _, bad := range []jetstream.Config{unknown, wrongCA, wrongName} {
		if err := failedOpen(t, ctx, bad); err == nil {
			t.Fatal("unverified TLS identity")
		}
	}
	for _, tt := range []struct{ role, target string }{
		{broker.Publisher, "orders.cancelled.v1"},
		{broker.Publisher, "$JS.API.STREAM.PURGE.ORDERS"},
		{broker.Publisher, "$JS.API.STREAM.MSG.GET.ORDERS"},
		{broker.Subscriber, subject},
		{broker.Subscriber, "$JS.API.CONSUMER.DELETE.ORDERS." + durable},
		{broker.Subscriber, "$JS.API.CONSUMER.MSG.NEXT.ORDERS.SECOND_ORDER_DRAFTED"},
		{broker.Subscriber, "$JS.ACK.ORDERS.SECOND_ORDER_DRAFTED.1.1.1.1.1"},
		{broker.AuditObserver, "$JS.ACK.ORDERS.AUDIT_ORDER_DRAFTED.1.1.1.1.1"},
		{broker.Recovery, "$JS.API.CONSUMER.CREATE.ORDERS.COPY"},
		{broker.Recovery, "$JS.API.STREAM.MSG.GET.PROJECTIONS"},
		{broker.Recovery, "$JS.API.DIRECT.GET.ORDERS"},
		{broker.Recovery, subject},
	} {
		c := open(t, s, tt.role)
		if err := c.Conn.Publish(tt.target, nil); err != nil {
			t.Fatal(err)
		}
		if err := c.Conn.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		if err := c.Conn.LastError(); !errors.Is(err, nats.ErrPermissionViolation) {
			t.Fatalf("%s could send to %s: %v", tt.role, tt.target, err)
		}
	}
	pub := open(t, s, broker.ProjectionPublisher)
	msg := message("projection")
	msg.Subject = "projection.applied.v1"
	if _, err := pub.Publish(ctx, "PROJECTIONS", msg); err != nil {
		t.Fatal(err)
	}
	approved := open(t, s, broker.ProjectionRecovery)
	projections, err := approved.JS.Stream(ctx, "PROJECTIONS")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := projections.GetMsg(ctx, 1); err != nil {
		t.Fatal(err)
	}
}

func TestStreamCapacity(t *testing.T) {
	s := broker.Start(t)
	ctx := t.Context()
	pub := open(t, s, broker.Publisher)
	reader := open(t, s, broker.Recovery)
	history, err := reader.JS.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	cfg := history.CachedInfo().Config
	if cfg.Retention != js.LimitsPolicy || cfg.Discard != js.DiscardNew || cfg.Storage != js.FileStorage || cfg.Replicas != 1 ||
		cfg.MaxMsgs != 256 || cfg.MaxAge != time.Hour || cfg.MaxBytes != 16<<20 || cfg.MaxMsgSize != 65536 || cfg.AllowDirect || cfg.Duplicates != 2*time.Second {
		t.Fatalf("effective stream limits: %+v", cfg)
	}
	for i := int64(1); i <= cfg.MaxMsgs; i++ {
		ack, err := pub.Publish(ctx, stream, message(strconv.FormatInt(i, 10)))
		if err != nil || ack.Sequence != uint64(i) {
			t.Fatal("fill", i, err)
		}
	}
	_, err = pub.JS.PublishMsg(ctx, message("over"), js.WithExpectStream(stream), js.WithRetryAttempts(0))
	if status, ok := errors.AsType[*js.APIError](err); !ok || !strings.Contains(status.Description, "maximum messages exceeded") {
		t.Fatal("expected capacity rejection", err)
	}
	if _, err := pub.Publish(ctx, stream, message("over")); !errors.Is(err, jetstream.ErrUnconfirmed) {
		t.Fatal("full stream", err)
	}
	history, err = open(t, s, broker.Recovery).JS.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	info := history.CachedInfo()
	if info.State.FirstSeq != 1 || info.State.LastSeq != uint64(cfg.MaxMsgs) || info.State.Msgs != uint64(cfg.MaxMsgs) {
		t.Fatalf("history changed: %+v", info.State)
	}
	first, err := history.GetMsg(ctx, 1)
	if err != nil || string(first.Data) != "fixture-1" {
		t.Fatal("oldest message evicted", err)
	}
}

func TestConsumerDrift(t *testing.T) {
	s := broker.Start(t)
	ctx := t.Context()
	sub := open(t, s, broker.Subscriber)
	spec := jetstream.ConsumerSpec{Stream: stream, Durable: durable, Subject: subject, HandlerBudget: time.Second}
	consumer, err := sub.Bind(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg := consumer.CachedInfo().Config
	admin := open(t, s, broker.Provisioner)
	for _, tc := range []struct {
		name   string
		change func(*js.ConsumerConfig)
	}{
		{"unlimited_deliver", func(c *js.ConsumerConfig) { c.MaxDeliver = -1; c.BackOff = nil }},
		{"short_ack_wait", func(c *js.ConsumerConfig) {
			c.AckWait = 10 * time.Millisecond
			c.BackOff = []time.Duration{c.AckWait, time.Second}
		}},
		{"short_later_backoff", func(c *js.ConsumerConfig) {
			c.AckWait = time.Second
			c.BackOff = []time.Duration{time.Second, 10 * time.Millisecond}
		}},
		{"max_ack_pending", func(c *js.ConsumerConfig) { c.MaxAckPending = 3 }},
		{"max_request_batch", func(c *js.ConsumerConfig) { c.MaxRequestBatch = 0 }},
		{"max_request_bytes", func(c *js.ConsumerConfig) { c.MaxRequestMaxBytes = 0 }},
		{"max_request_expires", func(c *js.ConsumerConfig) { c.MaxRequestExpires = 0 }},
	} {
		drift := cfg
		tc.change(&drift)
		if _, err := admin.JS.UpdateConsumer(ctx, stream, drift); err != nil {
			t.Fatalf("unable to inject %s drift: %v", tc.name, err)
		}
		if _, err := sub.Bind(ctx, spec); !errors.Is(err, jetstream.ErrConsumer) {
			t.Fatalf("accepted incompatible consumer (%s): %v", tc.name, err)
		}
	}
	for _, tc := range []struct {
		name   string
		spec   jetstream.ConsumerSpec
		change func(*js.ConsumerConfig)
	}{
		{"memory_storage", spec, func(c *js.ConsumerConfig) { c.MemoryStorage = true }},
		{"headers_only", spec, func(c *js.ConsumerConfig) { c.HeadersOnly = true }},
		{"ack_policy_all", spec, func(c *js.ConsumerConfig) { c.AckPolicy = js.AckAllPolicy }},
		{"deliver_policy_new", spec, func(c *js.ConsumerConfig) { c.DeliverPolicy = js.DeliverNewPolicy }},
		{"inactive_threshold", spec, func(c *js.ConsumerConfig) { c.InactiveThreshold = time.Minute }},
		{"empty_filter_subject", spec, func(c *js.ConsumerConfig) { c.FilterSubject = "" }},
		{"empty_spec_subject", jetstream.ConsumerSpec{Stream: stream, Durable: durable, HandlerBudget: time.Second}, func(c *js.ConsumerConfig) { c.FilterSubject = "" }},
		{"wrong_filter_subject", spec, func(c *js.ConsumerConfig) { c.FilterSubject = "orders.other.v1" }},
		{"multiple_filter_subjects", spec, func(c *js.ConsumerConfig) {
			c.FilterSubject = ""
			c.FilterSubjects = []string{subject, "orders.other.v1"}
		}},
	} {
		if err := admin.JS.DeleteConsumer(ctx, stream, durable); err != nil {
			t.Fatalf("delete consumer for %s: %v", tc.name, err)
		}
		if _, err := sub.Bind(ctx, spec); !errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("missing consumer Bind (%s) = %v, want ErrUnavailable", tc.name, err)
		}
		drift := cfg
		tc.change(&drift)
		if _, err := admin.JS.CreateConsumer(ctx, stream, drift); err != nil {
			t.Fatalf("create consumer for %s: %v", tc.name, err)
		}
		if _, err := sub.Bind(ctx, tc.spec); !errors.Is(err, jetstream.ErrConsumer) {
			t.Fatalf("accepted incompatible recreated consumer (%s): %v", tc.name, err)
		}
	}
	if err := admin.JS.DeleteConsumer(ctx, stream, durable); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.JS.CreateConsumer(ctx, stream, cfg); err != nil {
		t.Fatal(err)
	}
	customCfg := cfg
	customCfg.MaxAckPending = 8
	customCfg.MaxRequestMaxBytes = 256 << 10
	if _, err := admin.JS.UpdateConsumer(ctx, stream, customCfg); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Bind(ctx, spec); !errors.Is(err, jetstream.ErrConsumer) {
		t.Fatalf("default spec accepted custom consumer limits: %v", err)
	}
	customSpec := spec
	customSpec.MaxAckPending = 8
	customSpec.MaxRequestBytes = 256 << 10
	if _, err := sub.Bind(ctx, customSpec); err != nil {
		t.Fatalf("custom spec rejected matching consumer limits: %v", err)
	}
	if _, err := admin.JS.UpdateConsumer(ctx, stream, cfg); err != nil {
		t.Fatal(err)
	}
	consumer, err = sub.Bind(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	pub := open(t, s, broker.Publisher)
	if _, err := pub.Publish(ctx, stream, message("exhausted")); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= cfg.MaxDeliver; attempt++ {
		msg, err := consumer.Next(js.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		meta, err := msg.Metadata()
		if err != nil || meta.NumDelivered != uint64(attempt) {
			t.Fatal("redelivery", attempt, err)
		}
		if attempt < cfg.MaxDeliver {
			if err := msg.NakWithDelay(10 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
	}
	reader := open(t, s, broker.Recovery)
	alerts, err := reader.JS.Stream(ctx, "JS_ADVISORIES")
	if err != nil {
		t.Fatal(err)
	}
	timeout, cancel := context.WithTimeout(ctx, 7*time.Second)
	defer cancel()
	alert, err := backoff.Retry(timeout, func() (*js.RawStreamMsg, error) {
		msg, err := alerts.GetMsg(timeout, 1)
		if errors.Is(err, js.ErrMsgNotFound) {
			return nil, err
		}
		if err != nil {
			return nil, backoff.Permanent(err)
		}
		return msg, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	var event struct {
		Stream   string `json:"stream"`
		Consumer string `json:"consumer"`
		Sequence uint64 `json:"stream_seq"`
	}
	if err != nil || json.Unmarshal(alert.Data, &event) != nil || event.Stream != stream || event.Consumer != durable || event.Sequence != 1 {
		t.Fatal("advisory not retained", event, err)
	}
	if err := admin.JS.DeleteStream(ctx, stream); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(ctx, stream, message("no-stream")); !errors.Is(err, jetstream.ErrUnavailable) {
		t.Fatalf("publish with deleted stream = %v, want ErrUnavailable", err)
	}
}

func TestDrain(t *testing.T) {
	s := broker.Start(t)
	for _, tc := range []struct {
		name  string
		force bool
	}{
		{name: "graceful", force: false},
		{name: "forced", force: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := open(t, s, broker.Publisher)
			gate := make(chan struct{})
			releaseGate := sync.OnceFunc(func() { close(gate) })
			started := make(chan struct{})
			callbackDone := make(chan struct{})
			var drainWG sync.WaitGroup
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer func() {
				cancel()
				releaseGate()
				drainWG.Wait()
				pub.Conn.Close()
				select {
				case <-started:
					<-callbackDone
				default:
				}
			}()

			inbox := pub.Conn.NewInbox()
			if _, err := pub.Conn.Subscribe(inbox, func(*nats.Msg) {
				close(started)
				<-gate
				close(callbackDone)
			}); err != nil {
				t.Fatal(err)
			}
			msg := message(strconv.FormatBool(tc.force))
			msg.Reply = inbox
			if err := pub.Conn.PublishMsg(msg); err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("publish confirmation callback did not run")
			}
			done := make(chan error, 1)
			drainWG.Go(func() { done <- pub.Drain(ctx) })
			_, _ = backoff.Retry(ctx, func() (struct{}, error) {
				if pub.Conn.IsDraining() {
					return struct{}{}, nil
				}
				return struct{}{}, errors.New("connection not draining yet")
			}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)), backoff.WithMaxElapsedTime(0))
			if !pub.Conn.IsDraining() {
				t.Fatal("connection never paused in drain for the active callback")
			}
			select {
			case err := <-done:
				t.Fatal("Drain returned during the active callback", err)
			default:
			}
			if tc.force {
				cancel()
				err := <-done
				releaseGate()
				if !errors.Is(err, context.Canceled) {
					t.Fatal("forced drain", err)
				}
			} else {
				releaseGate()
				err := <-done
				cancel()
				if err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-callbackDone:
			case <-time.After(2 * time.Second):
				t.Fatal("callback did not exit")
			}
			if !pub.Conn.IsClosed() {
				t.Fatal("Drain returned before close")
			}
		})
	}
	pub := open(t, s, broker.Publisher)
	if err := pub.Conn.Publish("orders.cancelled.v1", nil); err != nil {
		t.Fatal(err)
	}
	if err := pub.Conn.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(pub.Conn.LastError(), nats.ErrPermissionViolation) {
		t.Fatalf("LastError = %v, want ErrPermissionViolation", pub.Conn.LastError())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := pub.Drain(ctx); !errors.Is(err, jetstream.ErrDrain) {
		t.Fatalf("Drain after permission violation = %v, want ErrDrain", err)
	}
	if !pub.Conn.IsClosed() {
		t.Fatal("Drain returned before close after permission violation")
	}
	if err := pub.Drain(ctx); !errors.Is(err, jetstream.ErrDrain) {
		t.Fatalf("Drain on already-closed connection = %v, want ErrDrain", err)
	}
}

func TestOpenReconnectOutlivesStartupDeadline(t *testing.T) {
	s := broker.Start(t)
	startup, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	c, err := jetstream.Open(startup, s.Config(broker.Publisher))
	cancel()
	if err != nil {
		t.Fatalf("initial Open failed: %v", err)
	}
	defer c.Conn.Close()
	if c.Conn.Opts.MaxReconnect != -1 || c.Conn.Opts.ReconnectBufSize != -1 || !c.Conn.Opts.SkipHostLookup || c.Conn.NumSubscriptions() != 0 {
		t.Fatalf("unexpected client options: maxReconnect=%d bufSize=%d skipHostLookup=%v subs=%d",
			c.Conn.Opts.MaxReconnect, c.Conn.Opts.ReconnectBufSize, c.Conn.Opts.SkipHostLookup, c.Conn.NumSubscriptions())
	}
	changes := c.Conn.StatusChanged(nats.RECONNECTING, nats.CONNECTED)
	defer c.Conn.RemoveStatusListener(changes)
	s.Restart(t)
	waitStatus(t, changes, nats.RECONNECTING)
	waitStatus(t, changes, nats.CONNECTED)
	if err := c.Conn.FlushTimeout(time.Second); err != nil {
		t.Fatalf("post-reconnect Flush failed: %v", err)
	}
}

func TestOpenPausedBroker(t *testing.T) {
	s := broker.Start(t)
	cfg := s.Config(broker.Publisher)

	t.Run("caller_canceled", func(t *testing.T) {
		s.Pause(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		timer := time.AfterFunc(100*time.Millisecond, cancel)
		defer timer.Stop()
		start := time.Now()
		err := failedOpen(t, ctx, cfg)
		elapsed := time.Since(start)
		if !errors.Is(err, context.Canceled) || errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("paused cancel Open = %v (elapsed %v), want context.Canceled", err, elapsed)
		}
		if elapsed >= time.Second {
			t.Fatalf("paused cancel Open waited %v, expected prompt cancellation", elapsed)
		}
	})

	c, err := jetstream.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open after broker resume failed: %v", err)
	}
	defer c.Conn.Close()
	ack, err := c.Publish(t.Context(), stream, message("after-resume"))
	if err != nil || ack.Sequence == 0 {
		t.Fatalf("publish after resume: ack=%v err=%v", ack, err)
	}
	drainCtx, drainCancel := context.WithTimeout(t.Context(), time.Second)
	defer drainCancel()
	if err := c.Drain(drainCtx); err != nil {
		t.Fatalf("drain after resume failed: %v", err)
	}
}

//go:build messaging

package resilience_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

func restoreCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func awaitRecovery(t *testing.T, condition string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", condition)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type brokerNode struct {
	url, config string
	process     *exec.Cmd
}

func (n *brokerNode) start(t *testing.T) {
	t.Helper()
	n.process = exec.CommandContext(t.Context(), "nats-server", "-c", n.config)
	restoreCheck(t, n.process.Start())
}

func (n *brokerNode) kill(t *testing.T) {
	t.Helper()
	restoreCheck(t, n.process.Process.Kill())
	_ = n.process.Wait()
	n.process = nil
}

type isolatedBroker struct {
	js.JetStream
	nodes map[string]*brokerNode
	token string
}

func startIsolatedBroker(t *testing.T, count int) *isolatedBroker {
	t.Helper()
	b := &isolatedBroker{nodes: map[string]*brokerNode{}, token: uuid.NewString()}
	var listeners []net.Listener
	reserve := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		restoreCheck(t, err)
		listeners = append(listeners, l)
		return l.Addr().String()
	}
	var routes, hosts []string
	for range count {
		routes = append(routes, reserve())
		hosts = append(hosts, reserve())
	}
	routeKey := uuid.NewString()
	for i, addr := range hosts {
		dir := t.TempDir()
		name := fmt.Sprintf("node%d", i)
		conf := fmt.Sprintf(`listen: %q
server_name: %q
authorization { token: %q }
jetstream { store_dir: %q, max_file_store: 64MB, max_mem_store: 8MB, sync_interval: always }
`, addr, name, b.token, filepath.Join(dir, "store"))
		if count > 1 {
			var peers []string
			for j, peer := range routes {
				if i != j {
					peers = append(peers, fmt.Sprintf("%q", "nats-route://peer:"+routeKey+"@"+peer))
				}
			}
			conf += fmt.Sprintf(`cluster {
  name: rehearsal
  listen: %q
  authorization { user: peer, password: %q }
  routes: [%s]
}
`, routes[i], routeKey, strings.Join(peers, ","))
		}
		node := &brokerNode{url: "nats://" + addr, config: filepath.Join(dir, "server.conf")}
		restoreCheck(t, os.WriteFile(node.config, []byte(conf), 0600))
		b.nodes[name] = node
		t.Cleanup(func() {
			if node.process != nil && node.process.Process != nil {
				_ = node.process.Process.Kill()
				_ = node.process.Wait()
			}
		})
	}
	for _, l := range listeners {
		restoreCheck(t, l.Close())
	}
	for _, node := range b.nodes {
		node.start(t)
	}
	var nc *nats.Conn
	awaitRecovery(t, "NATS connection", func() bool {
		var err error
		nc, err = nats.Connect(b.nodes["node0"].url, nats.Token(b.token), nats.Timeout(time.Second), nats.ReconnectWait(100*time.Millisecond))
		return err == nil
	})
	t.Cleanup(nc.Close)
	var err error
	b.JetStream, err = js.New(nc)
	restoreCheck(t, err)
	return b
}

const (
	draftStream     = "ORDERS"
	draftSubject    = "orders.drafted.v1"
	auditDurable    = "AUDIT_ORDER_DRAFTED"
	auditSubscriber = "audit.order_drafted"
)

func (b *isolatedBroker) provision(t *testing.T, name, subject string) js.Stream {
	t.Helper()
	var stream js.Stream
	awaitRecovery(t, "stream provision for "+name, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var err error
		stream, err = b.CreateOrUpdateStream(ctx, js.StreamConfig{
			Name: name, Subjects: []string{subject}, Replicas: len(b.nodes), Storage: js.FileStorage, Retention: js.LimitsPolicy, Discard: js.DiscardNew,
			MaxAge: time.Hour, MaxMsgs: 128, MaxBytes: 1 << 20, MaxMsgSize: 32 << 10, Duplicates: 2 * time.Second,
		})
		return err == nil
	})
	return stream
}

func auditPull(t *testing.T, stream js.Stream, durable string, start uint64, ackWait time.Duration) js.Consumer {
	t.Helper()
	consumer, err := stream.CreateConsumer(t.Context(), js.ConsumerConfig{
		Durable: durable, AckPolicy: js.AckExplicitPolicy, AckWait: ackWait, MaxDeliver: 2, MaxAckPending: 1, FilterSubject: draftSubject,
		DeliverPolicy: js.DeliverByStartSequencePolicy, OptStartSeq: start, Replicas: stream.CachedInfo().Config.Replicas,
	})
	restoreCheck(t, err)
	return consumer
}

func pullAt(t *testing.T, consumer js.Consumer, sequence, delivered uint64) js.Msg {
	t.Helper()
	m, err := consumer.Next(js.FetchMaxWait(8 * time.Second))
	restoreCheck(t, err)
	meta, err := m.Metadata()
	restoreCheck(t, err)
	if meta.Sequence.Stream != sequence || meta.NumDelivered != delivered {
		t.Fatalf("unexpected stream sequence %d, attempt %d", meta.Sequence.Stream, meta.NumDelivered)
	}
	return m
}

func replicated(t *testing.T, stream js.Stream, consumer js.Consumer) *js.ClusterInfo {
	t.Helper()
	current := func(c *js.ClusterInfo) bool {
		if c == nil || c.Leader == "" || len(c.Replicas) != 2 {
			return false
		}
		for _, peer := range c.Replicas {
			if !peer.Current || peer.Offline || peer.Lag != 0 {
				return false
			}
		}
		return true
	}
	awaitRecovery(t, "three current stream and durable replicas", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		si, err := stream.Info(ctx)
		if err != nil || !current(si.Cluster) {
			return false
		}
		ci, err := consumer.Info(ctx)
		return err == nil && current(ci.Cluster)
	})
	return stream.CachedInfo().Cluster
}

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/inventory/events/subscriber"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/outcome"
	payrelay "example.com/backend/examples/payments/events/worker"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type payProxy struct {
	ln     net.Listener
	cancel context.CancelFunc
	wg     sync.WaitGroup
	active atomic.Int64
	total  atomic.Int64
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

func startPayProxy(t *testing.T, target string) *payProxy {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	pCtx, pCancel := context.WithCancel(context.Background())
	p := &payProxy{ln: ln, cancel: pCancel}
	p.wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(pCtx, "tcp4", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				_ = client.Close()
				_ = upstream.Close()
				return
			}
			p.conns = append(p.conns, client, upstream)
			p.total.Add(1)
			p.active.Add(1)
			p.mu.Unlock()
			p.wg.Go(func() {
				var done sync.WaitGroup
				done.Add(2)
				go func() {
					defer done.Done()
					_, _ = io.Copy(upstream, client)
					_ = upstream.Close()
					_ = client.Close()
				}()
				go func() {
					defer done.Done()
					_, _ = io.Copy(client, upstream)
					_ = client.Close()
					_ = upstream.Close()
				}()
				done.Wait()
				p.active.Add(-1)
			})
		}
	})
	t.Cleanup(p.Close)
	return p
}

func (p *payProxy) Addr() string          { return p.ln.Addr().String() }
func (p *payProxy) Stats() (int64, int64) { return p.active.Load(), p.total.Load() }

func (p *payProxy) Close() {
	p.cancel()
	_ = p.ln.Close()
	p.mu.Lock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
}

func TestPaymentsRelayLifecycleAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "inventory", "app,worker")

	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "payments", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../events",
		Config: cluster.Config("payments_migrator"),
	})
	check(t, err)
	_, err = migrate.Run(ctx, migrate.Options{
		Owner: "inventory", Roles: []string{"app", "worker"},
		Dir: "../../inventory/migrations", VerifyFile: "../../inventory/verify.sql", Extension: "../../inventory/events",
		Config: cluster.Config("inventory_migrator"),
	})
	check(t, err)

	payAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	check(t, err)
	defer payAdmin.Close(context.Background())
	invAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("inventory"))
	check(t, err)
	defer invAdmin.Close(context.Background())

	payAppPool, err := postgres.NewPool(ctx, "payments", cluster.Config("payments_app"))
	check(t, err)
	defer payAppPool.Close()
	payWorkerPool, err := postgres.NewWorkerPool(ctx, "payments", cluster.Config("payments_worker"))
	check(t, err)
	defer payWorkerPool.Close()

	brk := broker.StartPayments(t)
	rawPubCfg := brk.Config(broker.Publisher)
	parsedBroker, err := url.Parse(rawPubCfg.URL)
	check(t, err)
	natsProxy := startPayProxy(t, parsedBroker.Host)
	proxiedJS := rawPubCfg
	proxiedJS.URL = "tls://" + natsProxy.Addr()

	relayBin := filepath.Join(t.TempDir(), "payments-relay")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", relayBin, "../events/cmd/relay")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build payments relay: %v\n%s", err, out)
	}

	writeCfg := func(t *testing.T, jsCfg jetstream.Config) string {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"Postgres":  cluster.Config("payments_worker"),
			"JetStream": jsCfg,
		})
		check(t, err)
		p := filepath.Join(t.TempDir(), "relay.yaml")
		check(t, os.WriteFile(p, raw, 0o600))
		return p
	}

	waitSQL := func(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			var ok bool
			check(t, conn.QueryRow(ctx, sql, args...).Scan(&ok))
			if ok {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("condition timed out: %s", sql)
	}

	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	onSettled, err := outcome.NewOnSettledTx()
	check(t, err)

	tenant := uuid.Must(uuid.NewV7())
	buyerPrincipal := uuid.Must(uuid.NewV7())

	recordSettledOutcome := func(t *testing.T, resID, orderID uuid.UUID, status provider.ChargeStatus, declineCode string) (paymentID, eventID string, pubJobID int64) {
		t.Helper()
		paymentID = uuid.Must(uuid.NewV7()).String()
		eventID = uuid.Must(uuid.NewV7()).String()
		o := payworker.Outcome{
			EventID:       eventID,
			TenantID:      tenant.String(),
			PaymentID:     paymentID,
			ReservationID: resID.String(),
			OrderID:       orderID.String(),
			Status:        status,
			DecidedAt:     time.Now().UTC(),
		}
		var provName, provCharge, declCode *string
		if status == provider.StatusSucceeded {
			o.ProviderName = "simpay"
			o.ProviderChargeID = "chg_" + paymentID[:8]
			o.EvidenceSource = payworker.EvidenceProviderDirect
			provName = &o.ProviderName
			provCharge = &o.ProviderChargeID
		} else {
			o.DeclineCode = declineCode
			o.EvidenceSource = payworker.EvidencePreSendRejected
			declCode = &o.DeclineCode
		}
		_, err := payAdmin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
			 status, provider_name, provider_charge_id, decline_code, evidence_source, outcome_event_id, pay_by, finalized_at)
			VALUES ($1,$2,$3,$4,$5,1500,'USD',$6,$7,$8,$9,$10,$11,now()+interval '5 minutes',now())`,
			paymentID, tenant, buyerPrincipal, resID, orderID,
			string(status), provName, provCharge, declCode, o.EvidenceSource, eventID)
		check(t, err)
		check(t, pgx.BeginFunc(ctx, payWorkerPool, func(tx pgx.Tx) error {
			return onSettled(ctx, tx, o)
		}))
		check(t, payAdmin.QueryRow(ctx, `SELECT id FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$1`, eventID).Scan(&pubJobID))
		return paymentID, eventID, pubJobID
	}

	invSub := runner.Subscriber{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		Stream:      subscriber.Stream,
		Subject:     subscriber.PaymentOutcome.Subject,
		CheckAccess: subscriber.CheckStockAccess,
		Apply:       subscriber.NewConsumerApply,
	}
	invSubCfg := func() runner.Config {
		return runner.Config{
			Postgres:        cluster.Config("inventory_worker"),
			JetStream:       brk.Config(broker.Subscriber),
			LogicalConsumer: subscriber.LogicalConsumer,
			Durable:         subscriber.DefaultDurable,
			Generation:      "g1",
		}
	}

	const sku = "RELAY-PAY-RECOVERY-1"
	_, err = invAdmin.Exec(ctx, "INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, 0)", tenant, sku)
	check(t, err)
	seedReservation := func(t *testing.T) (uuid.UUID, uuid.UUID) {
		t.Helper()
		resID := uuid.Must(uuid.NewV7())
		orderID := uuid.Must(uuid.NewV7())
		_, err := invAdmin.Exec(ctx, `INSERT INTO app.stock_reservation
			(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
			VALUES ($1,$2,$3,$4,$5,$6,1)`,
			tenant, resID, orderID, buyerPrincipal, uuid.Must(uuid.NewV7()), sku)
		check(t, err)
		return resID, orderID
	}

	t.Run("maintains_retained_payment_jobs_without_executing_charges", func(t *testing.T) {
		stuckPayID := uuid.Must(uuid.NewV7()).String()
		pendingPayID := uuid.Must(uuid.NewV7()).String()
		for _, pid := range []string{stuckPayID, pendingPayID} {
			check(t, pgx.BeginFunc(ctx, payAppPool, func(tx pgx.Tx) error {
				_, err := payenqueue.StartTx(ctx, tx, inserter, payenqueue.Spec{
					PaymentID:     pid,
					TenantID:      tenant.String(),
					PrincipalID:   buyerPrincipal.String(),
					ReservationID: uuid.Must(uuid.NewV7()).String(),
					OrderID:       uuid.Must(uuid.NewV7()).String(),
					AmountMinor:   1000,
					Currency:      "USD",
					PaymentToken:  "tok_never_run",
					PayBy:         time.Now().UTC().Add(5 * time.Minute),
				})
				return err
			}))
		}
		var stuckJobID, pendingJobID int64
		check(t, payAdmin.QueryRow(ctx, `SELECT id FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1`, stuckPayID).Scan(&stuckJobID))
		check(t, payAdmin.QueryRow(ctx, `SELECT id FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1`, pendingPayID).Scan(&pendingJobID))
		_, err := payAdmin.Exec(ctx, `UPDATE app.river_job
			SET state='running', attempt=1, attempted_at=now()-interval '2 minutes', attempted_by=ARRAY['dead-payment-worker']
			WHERE id=$1`, stuckJobID)
		check(t, err)

		r0, o0 := seedReservation(t)
		_, _, pubJobID := recordSettledOutcome(t, r0, o0, provider.StatusSucceeded, "")

		_, err = payAdmin.Exec(ctx, "REVOKE SELECT (binding) ON app.outbox_publication FROM payments_worker")
		check(t, err)
		defer func() {
			_, _ = payAdmin.Exec(context.Background(), "GRANT SELECT (binding) ON app.outbox_publication TO payments_worker")
		}()
		_, natsBefore := natsProxy.Stats()
		refused := exec.CommandContext(ctx, relayBin, "-f", writeCfg(t, proxiedJS))
		refused.Env = []string{}
		refusedOut, refusedErr := refused.CombinedOutput()
		if refusedErr == nil || string(refusedOut) != "payments relay failed job_access_check_failed\n" {
			t.Fatalf("revoked grant payments-relay got err=%v out=%q", refusedErr, refusedOut)
		}
		if natsOpen, natsTotal := natsProxy.Stats(); natsOpen != 0 || natsTotal != natsBefore {
			t.Fatalf("payments-relay dialed JetStream despite revoked DB grant: open=%d total=%d (before %d)", natsOpen, natsTotal, natsBefore)
		}
		_, err = payAdmin.Exec(ctx, "GRANT SELECT (binding) ON app.outbox_publication TO payments_worker")
		check(t, err)

		var relayErrBuf bytes.Buffer
		cmd := exec.CommandContext(ctx, relayBin, "-f", writeCfg(t, proxiedJS))
		cmd.Env = []string{}
		cmd.Stderr = &relayErrBuf
		check(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})

		waitSQL(t, payAdmin, `SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS'
			FROM app.river_job WHERE id=$1`, pubJobID)
		waitSQL(t, payAdmin, `SELECT state='available' AND attempt=1 FROM app.river_job WHERE id=$1`, stuckJobID)

		var pendingState string
		var pendingAttempt int
		var stuckStatus, pendingStatus string
		check(t, payAdmin.QueryRow(ctx, `SELECT
			(SELECT state::text FROM app.river_job WHERE id=$1),
			(SELECT attempt FROM app.river_job WHERE id=$1),
			(SELECT status FROM app.payments WHERE payment_id=$2),
			(SELECT status FROM app.payments WHERE payment_id=$3)`,
			pendingJobID, stuckPayID, pendingPayID).Scan(&pendingState, &pendingAttempt, &stuckStatus, &pendingStatus))
		if pendingState != "available" || pendingAttempt != 0 || stuckStatus != "pending" || pendingStatus != "pending" {
			t.Fatalf("relay unexpectedly executed payment job: pending=(%s,%d) statuses=(%s,%s)",
				pendingState, pendingAttempt, stuckStatus, pendingStatus)
		}

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil || relayErrBuf.Len() != 0 {
			t.Fatalf("payments-relay clean shutdown failed: err=%v stderr=%q", err, relayErrBuf.String())
		}

		_, err = payAdmin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, state, attempt, max_attempts)
			VALUES ('unknown_payment_v9', 'other', '{}', 'available', 0, 5)`)
		check(t, err)
		defer func() {
			_, _ = payAdmin.Exec(context.Background(), `DELETE FROM app.river_job WHERE kind = 'unknown_payment_v9'`)
		}()
		unknownCmd := exec.CommandContext(ctx, relayBin, "-f", writeCfg(t, proxiedJS))
		unknownCmd.Env = []string{}
		unknownOut, unknownErr := unknownCmd.CombinedOutput()
		if unknownErr == nil || !bytes.Contains(unknownOut, []byte("job_kind_unregistered")) {
			t.Fatalf("unknown kind payments-relay got err=%v out=%q", unknownErr, unknownOut)
		}
		_, err = payAdmin.Exec(ctx, `DELETE FROM app.river_job WHERE kind = 'unknown_payment_v9'`)
		check(t, err)
	})

	t.Run("outage_lost_puback_and_stop_after_puback_deliver_one_inventory_effect", func(t *testing.T) {
		r1, o1 := seedReservation(t)
		r2, o2 := seedReservation(t)
		r3, o3 := seedReservation(t)

		t.Run("broker_outage_then_recovery", func(t *testing.T) {
			brk.Stop(t)
			_, eventID, jobID := recordSettledOutcome(t, r1, o1, provider.StatusSucceeded, "")
			downCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			if err := payrelay.Relay().Run(ctx, downCfg); !errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("Run during broker outage = %v, want jetstream.ErrUnavailable", err)
			}
			var untouched bool
			check(t, payAdmin.QueryRow(ctx, `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("job modified during broker outage")
			}

			brk.Restart(t)
			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- payrelay.Relay().Run(runCtx, runCfg) }()
			defer func() { stopRun(); check(t, <-done) }()
			waitSQL(t, payAdmin, `SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS' FROM app.river_job WHERE id=$1`, jobID)

			subCtx, stopSub := context.WithCancel(ctx)
			subDone := make(chan error, 1)
			go func() { subDone <- invSub.Run(subCtx, invSubCfg()) }()
			defer func() { stopSub(); check(t, <-subDone) }()
			waitSQL(t, invAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
				AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)`,
				eventID, tenant, r1)
		})

		t.Run("lost_publish_confirmation_retried_with_same_event_and_one_effect", func(t *testing.T) {
			_, eventID, jobID := recordSettledOutcome(t, r2, o2, provider.StatusSucceeded, "")
			var original outbox.PublishEventV1
			check(t, payAdmin.QueryRow(ctx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := original.Message()
			check(t, err)

			pubClient, err := jetstream.Open(ctx, brk.Config(broker.Publisher))
			check(t, err)
			defer pubClient.Conn.Close()

			var sends atomic.Int32
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				done <- payrelay.Run(runCtx, payWorkerPool, func(workCtx context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
					if dst != original.Destination || m.Subject != wantMsg.Subject || m.Header.Get(js.MsgIDHeader) != eventID || !bytes.Equal(m.Data, wantMsg.Data) {
						t.Errorf("attempt altered payment event payload or headers")
						return nil, outbox.ErrInvalid
					}
					if sends.Add(1) == 1 {
						m.Reply = pubClient.Conn.NewInbox()
						m.Header.Set(js.ExpectedStreamHeader, dst)
						if err := pubClient.Conn.PublishMsg(m); err != nil {
							return nil, err
						}
						if err := pubClient.Conn.FlushWithContext(workCtx); err != nil {
							return nil, err
						}
						return nil, jetstream.ErrUnconfirmed
					}
					return pubClient.Publish(workCtx, dst, m)
				})
			}()
			defer func() { stopRun(); check(t, <-done) }()
			waitSQL(t, payAdmin, `SELECT state='completed' AND attempt=2 AND errors[1]->>'error'='publication_unconfirmed'
				AND metadata->'publication'->>'stream'='PAYMENTS' AND (metadata->'publication'->>'sequence')::bigint > 0
				FROM app.river_job WHERE id=$1`, jobID)

			var seq uint64
			check(t, payAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&seq))
			recClient, err := jetstream.Open(ctx, brk.Config(broker.Recovery))
			check(t, err)
			defer recClient.Conn.Close()
			stream, err := recClient.JS.Stream(ctx, subscriber.Stream)
			check(t, err)
			raw, err := stream.GetMsg(ctx, seq)
			check(t, err)
			if raw.Header.Get("ce-id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
				t.Fatal("broker record differed from original payment outcome")
			}

			subCtx, stopSub := context.WithCancel(ctx)
			subDone := make(chan error, 1)
			go func() { subDone <- invSub.Run(subCtx, invSubCfg()) }()
			defer func() { stopSub(); check(t, <-subDone) }()
			waitSQL(t, invAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
				AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)
				AND NOT EXISTS (TABLE app.inbox_quarantine)`, eventID, tenant, r2)
		})

		t.Run("stop_after_puback_before_completion_redelivers_with_single_release_effect", func(t *testing.T) {
			_, eventID, jobID := recordSettledOutcome(t, r3, o3, provider.StatusDeclined, "card_declined")
			var original outbox.PublishEventV1
			check(t, payAdmin.QueryRow(ctx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := original.Message()
			check(t, err)

			pubClient, err := jetstream.Open(ctx, brk.Config(broker.Publisher))
			check(t, err)
			defer pubClient.Conn.Close()

			var firstSeq uint64
			firstCtx, interruptFirst := context.WithCancel(ctx)
			defer interruptFirst()
			check(t, payrelay.Run(firstCtx, payWorkerPool, func(workCtx context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
				ack, err := pubClient.Publish(workCtx, dst, m)
				if err != nil {
					return nil, err
				}
				firstSeq = ack.Sequence
				interruptFirst()
				<-workCtx.Done()
				return nil, workCtx.Err()
			}))
			if firstSeq == 0 {
				t.Fatal("first publish did not obtain PubAck")
			}
			var uncompleted bool
			check(t, payAdmin.QueryRow(ctx, `SELECT state IN ('available','retryable','scheduled') AND finalized_at IS NULL
				AND NOT metadata ? 'publication' FROM app.river_job WHERE id=$1`, jobID).Scan(&uncompleted))
			if !uncompleted {
				t.Fatal("job unexpectedly marked completed after stop before completion")
			}

			time.Sleep(2200 * time.Millisecond)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE id=$1`, jobID)
			check(t, err)

			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- payrelay.Relay().Run(runCtx, runCfg) }()
			defer func() { stopRun(); check(t, <-done) }()
			waitSQL(t, payAdmin, `SELECT state='completed' AND (metadata->'publication'->>'sequence')::bigint > $2
				FROM app.river_job WHERE id=$1`, jobID, firstSeq)

			var secondSeq uint64
			check(t, payAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&secondSeq))
			recClient, err := jetstream.Open(ctx, brk.Config(broker.Recovery))
			check(t, err)
			defer recClient.Conn.Close()
			stream, err := recClient.JS.Stream(ctx, subscriber.Stream)
			check(t, err)
			for _, seq := range []uint64{firstSeq, secondSeq} {
				raw, err := stream.GetMsg(ctx, seq)
				check(t, err)
				if raw.Subject != wantMsg.Subject || raw.Header.Get("ce-id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
					t.Fatalf("sequence %d altered message content", seq)
				}
			}

			obsCons, err := recClient.JS.Consumer(ctx, subscriber.Stream, subscriber.DefaultDurable)
			check(t, err)
			subCtx, stopSub := context.WithCancel(ctx)
			subDone := make(chan error, 1)
			go func() { subDone <- invSub.Run(subCtx, invSubCfg()) }()
			defer func() { stopSub(); check(t, <-subDone) }()
			deadline := time.Now().Add(15 * time.Second)
			for {
				info, err := obsCons.Info(ctx)
				check(t, err)
				if info.AckFloor.Stream >= secondSeq && info.NumPending == 0 && info.NumAckPending == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("subscriber did not acknowledge redelivered sequence %d: %+v", secondSeq, info)
				}
				time.Sleep(25 * time.Millisecond)
			}

			var (
				avail         int64
				inboxCount    int
				decisionCount int
				quarantineCnt int
			)
			check(t, invAdmin.QueryRow(ctx, `SELECT
				(SELECT available FROM app.stock_item WHERE tenant_id=$1 AND sku=$2),
				(SELECT count(*) FROM app.inbox WHERE event_id=$3),
				(SELECT count(*) FROM app.stock_reservation_decision WHERE tenant_id=$1 AND reservation_id=$4 AND outcome='released'),
				(SELECT count(*) FROM app.inbox_quarantine)`,
				tenant, sku, eventID, r3).Scan(&avail, &inboxCount, &decisionCount, &quarantineCnt))
			if avail != 1 || inboxCount != 1 || decisionCount != 1 || quarantineCnt != 0 {
				t.Fatalf("expected single release effect after duplicate publish: avail=%d inbox=%d decision=%d quarantine=%d",
					avail, inboxCount, decisionCount, quarantineCnt)
			}
		})
	})
}

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/inventory"
	inventoryevents "example.com/backend/examples/inventory/events"
	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	paymentsevents "example.com/backend/examples/payments/events"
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
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPaymentsRelayLifecycleAndRecovery(t *testing.T) {
	ctx := t.Context()

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "inventory", "app,worker")

	_, err := migrate.Run(ctx, migrate.Options{
		Owner:           "payments",
		Roles:           []string{"app", "worker"},
		River:           jobsmigrate.River{},
		Migrations:      payments.MigrationsFS,
		VerifySQL:       payments.VerifySQL,
		ExtraMigrations: []fs.FS{paymentsevents.MigrationsFS},
		ExtraVerifySQL:  []string{paymentsevents.VerifySQL},
		Config:          cluster.Config("payments_migrator"),
	})
	check(t, err)
	_, err = migrate.Run(ctx, migrate.Options{
		Owner:           "inventory",
		Roles:           []string{"app", "worker"},
		Migrations:      inventory.MigrationsFS,
		VerifySQL:       inventory.VerifySQL,
		ExtraMigrations: []fs.FS{inventoryevents.MigrationsFS},
		ExtraVerifySQL:  []string{inventoryevents.VerifySQL},
		Config:          cluster.Config("inventory_migrator"),
	})
	check(t, err)

	payAdmin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	invAdmin := connectAdmin(t, ctx, cluster.AdminDSN("inventory"))

	payAppPool := openPool(t, "payments", cluster.Config("payments_app"))
	payWorkerPool := openWorkerPool(t, "payments", cluster.Config("payments_worker"))

	brk := broker.StartPayments(t)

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

	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	onSettled, err := outcome.NewOnSettledTx()
	check(t, err)

	tenant := uuid.NewV7()
	buyerPrincipal := uuid.NewV7()

	recordSettledOutcome := func(t *testing.T, resID, orderID uuid.UUID, status provider.ChargeStatus, declineCode string) (paymentID, eventID string, pubJobID int64) {
		t.Helper()
		subCtx := t.Context()
		paymentID = uuid.NewV7().String()
		eventID = uuid.NewV7().String()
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
			provName = new(o.ProviderName)
			provCharge = new(o.ProviderChargeID)
		} else {
			o.DeclineCode = declineCode
			o.EvidenceSource = payworker.EvidencePreSendRejected
			declCode = new(o.DeclineCode)
		}
		_, err := payAdmin.Exec(subCtx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
			 status, provider_name, provider_charge_id, decline_code, evidence_source, outcome_event_id, pay_by, finalized_at)
			VALUES ($1,$2,$3,$4,$5,1500,'USD',$6,$7,$8,$9,$10,$11,now()+interval '5 minutes',now())`,
			paymentID, tenant, buyerPrincipal, resID, orderID,
			string(status), provName, provCharge, declCode, o.EvidenceSource, eventID)
		check(t, err)
		check(t, pgx.BeginFunc(subCtx, payWorkerPool, func(tx pgx.Tx) error {
			return onSettled(subCtx, tx, o)
		}))
		check(t, payAdmin.QueryRow(subCtx, `SELECT id FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$1`, eventID).Scan(&pubJobID))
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
		resID := uuid.NewV7()
		orderID := uuid.NewV7()
		_, err := invAdmin.Exec(t.Context(), `INSERT INTO app.stock_reservation
			(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
			VALUES ($1,$2,$3,$4,$5,$6,1)`,
			tenant, resID, orderID, buyerPrincipal, uuid.NewV7(), sku)
		check(t, err)
		return resID, orderID
	}

	t.Run("maintains_retained_payment_jobs_without_executing_charges", func(t *testing.T) {
		subCtx := t.Context()
		stuckPayID := uuid.NewV7().String()
		pendingPayID := uuid.NewV7().String()
		for _, pid := range []string{stuckPayID, pendingPayID} {
			check(t, pgx.BeginFunc(subCtx, payAppPool, func(tx pgx.Tx) error {
				_, err := payenqueue.StartTx(subCtx, tx, inserter, payenqueue.Spec{
					PaymentID:     pid,
					TenantID:      tenant.String(),
					PrincipalID:   buyerPrincipal.String(),
					ReservationID: uuid.NewV7().String(),
					OrderID:       uuid.NewV7().String(),
					AmountMinor:   1000,
					Currency:      "USD",
					PaymentToken:  "tok_never_run",
					PayBy:         time.Now().UTC().Add(5 * time.Minute),
				})
				return err
			}))
		}
		var stuckJobID, pendingJobID int64
		check(t, payAdmin.QueryRow(subCtx, `SELECT id FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1`, stuckPayID).Scan(&stuckJobID))
		check(t, payAdmin.QueryRow(subCtx, `SELECT id FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1`, pendingPayID).Scan(&pendingJobID))
		_, err := payAdmin.Exec(subCtx, `UPDATE app.river_job
			SET state='running', attempt=1, attempted_at=now()-interval '2 minutes', attempted_by=ARRAY['dead-payment-worker']
			WHERE id=$1`, stuckJobID)
		check(t, err)

		r0, o0 := seedReservation(t)
		_, _, pubJobID := recordSettledOutcome(t, r0, o0, provider.StatusSucceeded, "")

		relayProc := probe.StartProcess(t, probe.ProcessConfig{
			Env:       []string{},
			WaitDelay: 10 * time.Second,
		}, relayBin, "-f", writeCfg(t, brk.Config(broker.Publisher)))

		awaitSQLOrDone(t, subCtx, payAdmin, relayProc.Done(), relayProc.Wait, 20*time.Second, 25*time.Millisecond,
			`SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS'
				FROM app.river_job WHERE id=$1`, pubJobID)
		awaitSQLOrDone(t, subCtx, payAdmin, relayProc.Done(), relayProc.Wait, 20*time.Second, 25*time.Millisecond,
			`SELECT state='available' AND attempt=1 FROM app.river_job WHERE id=$1`, stuckJobID)

		var pendingState string
		var pendingAttempt int
		var stuckStatus, pendingStatus string
		check(t, payAdmin.QueryRow(subCtx, `SELECT
			(SELECT state::text FROM app.river_job WHERE id=$1),
			(SELECT attempt FROM app.river_job WHERE id=$1),
			(SELECT status FROM app.payments WHERE payment_id=$2),
			(SELECT status FROM app.payments WHERE payment_id=$3)`,
			pendingJobID, stuckPayID, pendingPayID).Scan(&pendingState, &pendingAttempt, &stuckStatus, &pendingStatus))
		if pendingState != "available" || pendingAttempt != 0 || stuckStatus != "pending" || pendingStatus != "pending" {
			t.Fatalf("relay unexpectedly executed payment job: pending=(%s,%d) statuses=(%s,%s)",
				pendingState, pendingAttempt, stuckStatus, pendingStatus)
		}

		if relayErr := relayProc.Stop(); relayErr != nil || relayProc.Stderr() != "" {
			t.Fatalf("payments-relay clean shutdown failed: err=%v stderr=%q", relayErr, relayProc.Stderr())
		}
	})

	t.Run("outage_lost_puback_and_stop_after_puback_deliver_one_inventory_effect", func(t *testing.T) {
		r1, o1 := seedReservation(t)
		r2, o2 := seedReservation(t)
		r3, o3 := seedReservation(t)

		t.Run("broker_outage_then_recovery", func(t *testing.T) {
			subCtx := t.Context()
			brk.Stop(t)
			restarted := false
			defer func() {
				if !restarted {
					brk.Restart(t)
				}
			}()
			_, eventID, jobID := recordSettledOutcome(t, r1, o1, provider.StatusSucceeded, "")
			downCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			if err := payrelay.Relay().Run(subCtx, downCfg); !errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("Run during broker outage = %v, want jetstream.ErrUnavailable", err)
			}
			var untouched bool
			check(t, payAdmin.QueryRow(subCtx, `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("job modified during broker outage")
			}

			brk.Restart(t)
			restarted = true
			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return payrelay.Relay().Run(runCtx, runCfg)
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS' FROM app.river_job WHERE id=$1`, jobID)
			check(t, stopRelay())

			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			awaitSQLOrDone(t, subCtx, invAdmin, subDone, subErr, 20*time.Second, 25*time.Millisecond,
				`SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
					AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)`,
				eventID, tenant, r1)
			check(t, stopSub())
		})

		t.Run("lost_publish_confirmation_retried_with_same_event_and_one_effect", func(t *testing.T) {
			subCtx := t.Context()
			_, eventID, jobID := recordSettledOutcome(t, r2, o2, provider.StatusSucceeded, "")
			var original outbox.PublishEventV1
			check(t, payAdmin.QueryRow(subCtx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := original.Message()
			check(t, err)

			pubClient, err := jetstream.Open(subCtx, brk.Config(broker.Publisher))
			check(t, err)
			t.Cleanup(pubClient.Conn.Close)

			var sends atomic.Int32
			var payloadMismatch atomic.Bool
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return payrelay.Run(runCtx, payWorkerPool, func(workCtx context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
					if dst != original.Destination || m.Subject != wantMsg.Subject || m.Header.Get(js.MsgIDHeader) != eventID || !bytes.Equal(m.Data, wantMsg.Data) {
						payloadMismatch.Store(true)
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
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND attempt=2 AND errors[1]->>'error'='publication_unconfirmed'
					AND metadata->'publication'->>'stream'='PAYMENTS' AND (metadata->'publication'->>'sequence')::bigint > 0
					FROM app.river_job WHERE id=$1`, jobID)
			check(t, stopRelay())
			if payloadMismatch.Load() {
				t.Fatal("attempt altered payment event payload or headers")
			}

			var seq uint64
			check(t, payAdmin.QueryRow(subCtx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&seq))
			recClient, err := jetstream.Open(subCtx, brk.Config(broker.Recovery))
			check(t, err)
			t.Cleanup(recClient.Conn.Close)
			stream, err := recClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			raw, err := stream.GetMsg(subCtx, seq)
			check(t, err)
			if raw.Header.Get("ce-id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
				t.Fatal("broker record differed from original payment outcome")
			}

			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			awaitSQLOrDone(t, subCtx, invAdmin, subDone, subErr, 20*time.Second, 25*time.Millisecond,
				`SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
					AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)
					AND NOT EXISTS (TABLE app.inbox_quarantine)`, eventID, tenant, r2)
			check(t, stopSub())
		})

		t.Run("stop_after_puback_before_completion_redelivers_with_single_release_effect", func(t *testing.T) {
			subCtx := t.Context()
			provClient, err := jetstream.Open(subCtx, brk.Config(broker.Provisioner))
			check(t, err)
			t.Cleanup(provClient.Conn.Close)
			provStream, err := provClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			streamCfg := provStream.CachedInfo().Config
			origDuplicates := streamCfg.Duplicates
			streamCfg.Duplicates = 200 * time.Millisecond
			_, err = provClient.JS.UpdateStream(subCtx, streamCfg)
			check(t, err)
			t.Cleanup(func() {
				restoreCtx, cancelRestore := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
				defer cancelRestore()
				streamCfg.Duplicates = origDuplicates
				_, _ = provClient.JS.UpdateStream(restoreCtx, streamCfg)
			})

			_, eventID, jobID := recordSettledOutcome(t, r3, o3, provider.StatusDeclined, "card_declined")
			var original outbox.PublishEventV1
			check(t, payAdmin.QueryRow(subCtx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := original.Message()
			check(t, err)

			pubClient, err := jetstream.Open(subCtx, brk.Config(broker.Publisher))
			check(t, err)
			t.Cleanup(pubClient.Conn.Close)

			var firstSeq uint64
			firstCtx, interruptFirst := context.WithCancel(subCtx)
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
			check(t, payAdmin.QueryRow(subCtx, `SELECT state IN ('available','retryable','scheduled') AND finalized_at IS NULL
				AND NOT metadata ? 'publication' FROM app.river_job WHERE id=$1`, jobID).Scan(&uncompleted))
			if !uncompleted {
				t.Fatal("job unexpectedly marked completed after stop before completion")
			}

			recClient, err := jetstream.Open(subCtx, brk.Config(broker.Recovery))
			check(t, err)
			t.Cleanup(recClient.Conn.Close)
			stream, err := recClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			firstMsg, err := stream.GetMsg(subCtx, firstSeq)
			check(t, err)
			if wait := time.Until(firstMsg.Time.Add(streamCfg.Duplicates + 100*time.Millisecond)); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-subCtx.Done():
					timer.Stop()
					t.Fatal(subCtx.Err())
				}
			}

			tag, err := payAdmin.Exec(subCtx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE id=$1`, jobID)
			check(t, err)
			if tag.RowsAffected() != 1 {
				t.Fatalf("expected 1 updated relay job, got %d", tag.RowsAffected())
			}

			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return payrelay.Relay().Run(runCtx, runCfg)
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND (metadata->'publication'->>'sequence')::bigint > $2
					FROM app.river_job WHERE id=$1`, jobID, firstSeq)
			check(t, stopRelay())

			var secondSeq uint64
			check(t, payAdmin.QueryRow(subCtx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&secondSeq))
			for _, seq := range []uint64{firstSeq, secondSeq} {
				raw, err := stream.GetMsg(subCtx, seq)
				check(t, err)
				if raw.Subject != wantMsg.Subject || raw.Header.Get("ce-id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
					t.Fatalf("sequence %d altered message content", seq)
				}
			}

			obsCons, err := recClient.JS.Consumer(subCtx, subscriber.Stream, subscriber.DefaultDurable)
			check(t, err)
			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			ackCtx, cancelAck := context.WithTimeout(subCtx, 15*time.Second)
			defer cancelAck()
			pending := errors.New("redelivered sequence not acknowledged")
			var lastInfo *js.ConsumerInfo
			if _, err := backoff.Retry(ackCtx, func() (struct{}, error) {
				select {
				case <-subDone:
					if runErr := subErr(); runErr != nil {
						return struct{}{}, backoff.Permanent(fmt.Errorf("subscriber exited early: %w", runErr))
					}
					return struct{}{}, backoff.Permanent(errors.New("subscriber exited early"))
				default:
				}
				info, infoErr := obsCons.Info(ackCtx)
				if infoErr != nil {
					return struct{}{}, backoff.Permanent(infoErr)
				}
				lastInfo = info
				if info.AckFloor.Stream >= secondSeq && info.NumPending == 0 && info.NumAckPending == 0 {
					return struct{}{}, nil
				}
				return struct{}{}, pending
			}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
				t.Fatalf("subscriber did not acknowledge redelivered sequence %d: err=%v info=%+v", secondSeq, err, lastInfo)
			}
			check(t, stopSub())

			var (
				avail         int64
				inboxCount    int
				decisionCount int
				quarantineCnt int
			)
			check(t, invAdmin.QueryRow(subCtx, `SELECT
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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/producer"
	eventsrepair "example.com/backend/examples/invitations/events/repair"
	relayworker "example.com/backend/examples/invitations/events/worker"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type savedObligation struct {
	invID   string
	eventID string
	jobID   int64
	pub     outbox.PublishEventV1
}

type publicationRepairSuite struct {
	cluster       *pgtest.Cluster
	brokerSrv     *broker.Server
	invAdmin      *pgx.Conn
	invAppPool    *pgxpool.Pool
	invWorkerPool *pgxpool.Pool
	publisher     *jetstream.Client
	provisioner   *jetstream.Client
	recClient     *jetstream.Client
	workDir       string
	repairBin     string
	approvalPath  string
	cfgPath       string
	enqueueEvent  func(context.Context, pgx.Tx, string) error
	teamID        string
	creatorID     string
}

func newPublicationRepairSuite(t *testing.T) *publicationRepairSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	invAppPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	invWorkerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))

	_, err := invAppPool.Exec(t.Context(), "SELECT 1 FROM app.publication_repair LIMIT 0")
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("invitations_app reading app.publication_repair = %v, want 42501", err)
	}
	check(t, eventsrepair.CheckAccess(t.Context(), invWorkerPool))

	brokerSrv := broker.StartInvitations(t)
	workDir := t.TempDir()
	repairBin := buildBinary(t, workDir, "publication-repair", "../events/cmd/publication-repair")
	enqueueEvent, err := producer.New()
	check(t, err)

	s := &publicationRepairSuite{
		cluster:       cluster,
		brokerSrv:     brokerSrv,
		invAdmin:      invAdmin,
		invAppPool:    invAppPool,
		invWorkerPool: invWorkerPool,
		publisher:     connect(t, brokerSrv, broker.Publisher),
		provisioner:   connect(t, brokerSrv, broker.Provisioner),
		recClient:     connect(t, brokerSrv, broker.Recovery),
		workDir:       workDir,
		repairBin:     repairBin,
		approvalPath:  filepath.Join(workDir, "approval.json"),
		enqueueEvent:  enqueueEvent,
		teamID:        uuid.NewV7().String(),
		creatorID:     uuid.NewV7().String(),
	}
	s.cfgPath = s.writeRepairConfig(t, "repair.json", broker.Recovery, "ops-invitations", s.approvalPath)
	return s
}

func (s *publicationRepairSuite) saveObligation(t *testing.T, recipient string) savedObligation {
	t.Helper()
	ctx := t.Context()
	invID := uuid.NewV7().String()
	check(t, pgx.BeginFunc(ctx, s.invAppPool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1,$2,$3,$4)`,
			s.teamID, invID, s.creatorID, recipient); err != nil {
			return err
		}
		return s.enqueueEvent(ctx, tx, invID)
	}))
	var ob savedObligation
	ob.invID = invID
	check(t, s.invAdmin.QueryRow(ctx, `SELECT id, args->>'event_id', args FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&ob.jobID, &ob.eventID, &ob.pub))
	_, err := s.invAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE id=$1", ob.jobID)
	check(t, err)
	return ob
}

func (s *publicationRepairSuite) exhaustRelay(t *testing.T, ob savedObligation, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return relayworker.Run(runCtx, s.invWorkerPool, publish)
	})
	awaitSQLOrDone(t, t.Context(), s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond,
		`SELECT state='discarded' AND attempt=1 AND finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, ob.jobID)
	check(t, stopRun())
}

func (s *publicationRepairSuite) writeRepairConfig(t *testing.T, name, role, operator, approvalPath string) string {
	t.Helper()
	return writeJSONFile(t, s.workDir, name, eventsrepair.Config{
		Postgres:     s.cluster.Config("invitations_worker"),
		JetStream:    s.brokerSrv.Config(role),
		Operator:     operator,
		ApprovalFile: approvalPath,
	})
}

func (s *publicationRepairSuite) invokeRepair(t *testing.T, cfgFile string, a eventsrepair.Approval, wantErr string) eventsrepair.Report {
	t.Helper()
	raw, err := json.Marshal(a)
	check(t, err)
	check(t, os.WriteFile(s.approvalPath, raw, 0o600))
	cmd := exec.CommandContext(t.Context(), s.repairBin, "-f", cfgFile)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	if wantErr != "" {
		if err == nil {
			t.Fatalf("publication-repair(%s) succeeded unexpectedly: stdout=%s", a.Action, stdout.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("failed publication-repair wrote stdout: %q", stdout.String())
		}
		if strings.TrimSpace(stderr.String()) != wantErr {
			t.Fatalf("publication-repair(%s) stderr = %q, want %q", a.Action, stderr.String(), wantErr)
		}
		if strings.Contains(stderr.String(), a.EventID) {
			t.Fatalf("stderr exposed event_id: %q", stderr.String())
		}
		return eventsrepair.Report{}
	}
	if err != nil {
		t.Fatalf("publication-repair(%s) failed: %v\nstderr: %s", a.Action, err, stderr.String())
	}
	var rep eventsrepair.Report
	check(t, json.Unmarshal(stdout.Bytes(), &rep))
	var fields map[string]jsontext.Value
	check(t, json.Unmarshal(stdout.Bytes(), &fields))
	if fields["eligible_for_retry"] == nil || fields["stream_created_at"] == nil {
		t.Fatalf("missing repair decision or stream creation time in %s", stdout.String())
	}
	return rep
}

func TestInvitationsPublicationRepair(t *testing.T) {
	s := newPublicationRepairSuite(t)
	t.Run("explicit_config_required", s.testExplicitConfigRequired)
	t.Run("access_guards_dispose_and_retry_recovery", s.testAccessGuardsDisposeAndRetryRecovery)
	t.Run("concurrent_stream_growth_refuses_inspection", s.testConcurrentStreamGrowthRefusesInspection)
	t.Run("confirmed_metadata_blocks_retry", s.testConfirmedMetadataBlocksRetry)
	t.Run("incomplete_history_purged_prefix_and_recreated_stream", s.testIncompleteHistoryPurgedPrefixAndRecreatedStream)
	t.Run("database_errors_distinct_from_ineligible_and_history", s.testDatabaseErrorsDistinctFromIneligibleAndHistory)
}

func (s *publicationRepairSuite) testExplicitConfigRequired(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), s.repairBin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err == nil || stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != recovery.ErrUsage.Error() {
		t.Fatalf("missing -f: err=%v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
	}
}

func (s *publicationRepairSuite) testAccessGuardsDisposeAndRetryRecovery(t *testing.T) {
	ctx := t.Context()
	const acceptedEmail = "lost-puback@example.test"
	acceptedOb := s.saveObligation(t, acceptedEmail)
	var acceptedSeq atomic.Uint64
	s.exhaustRelay(t, acceptedOb, func(work context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
		ack, err := s.publisher.Publish(work, dst, m)
		if err != nil {
			return nil, err
		}
		acceptedSeq.Store(ack.Sequence)
		return nil, jetstream.ErrUnconfirmed
	})
	wantAcceptedSeq := acceptedSeq.Load()
	if wantAcceptedSeq == 0 {
		t.Fatal("lost-puback publish did not receive a stream sequence")
	}

	const missingEmail = "never-published@example.test"
	missingOb := s.saveObligation(t, missingEmail)
	s.exhaustRelay(t, missingOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, jetstream.ErrUnavailable
	})

	denied := eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "intruder", Action: eventsrepair.ActionInspect, Reason: "unauthorized actor",
	}
	s.invokeRepair(t, s.cfgPath, denied, recovery.ErrApproval.Error())

	unauthNatsCfg := s.writeRepairConfig(t, "repair-unauth-nats.json", broker.Publisher, "ops-invitations", s.approvalPath)
	validInspectMissing := eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "diagnose exhausted relay",
	}
	s.invokeRepair(t, unauthNatsCfg, validInspectMissing, outboxrepair.ErrHistory.Error())

	var savedBinding []byte
	check(t, s.invAdmin.QueryRow(ctx, "SELECT binding FROM app.outbox_publication WHERE job_id=$1", missingOb.jobID).Scan(&savedBinding))
	_, err := s.invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE job_id=$2", make([]byte, 32), missingOb.jobID)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.invAdmin.Exec(cleanCtx, "UPDATE app.outbox_publication SET binding=$1 WHERE job_id=$2", savedBinding, missingOb.jobID)
	}()
	s.invokeRepair(t, s.cfgPath, validInspectMissing, outboxrepair.ErrIneligible.Error())
	_, err = s.invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE job_id=$2", savedBinding, missingOb.jobID)
	check(t, err)

	_, err = s.invAdmin.Exec(ctx, "REVOKE INSERT ON app.publication_repair FROM invitations_worker")
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.invAdmin.Exec(cleanCtx, "GRANT INSERT ON app.publication_repair TO invitations_worker")
	}()
	s.invokeRepair(t, s.cfgPath, validInspectMissing, eventsrepair.ErrAccess.Error())
	_, err = s.invAdmin.Exec(ctx, "GRANT INSERT ON app.publication_repair TO invitations_worker")
	check(t, err)

	_, err = s.invAdmin.Exec(ctx, "REVOKE UPDATE (metadata) ON app.river_job FROM invitations_worker")
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.invAdmin.Exec(cleanCtx, "GRANT UPDATE (metadata) ON app.river_job TO invitations_worker")
	}()
	s.invokeRepair(t, s.cfgPath, validInspectMissing, eventsrepair.ErrAccess.Error())
	_, err = s.invAdmin.Exec(ctx, "GRANT UPDATE (metadata) ON app.river_job TO invitations_worker")
	check(t, err)

	repAcceptedInspect := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "check lost puback",
	}, "")
	if repAcceptedInspect.AcceptedSeq != wantAcceptedSeq || repAcceptedInspect.EligibleForRetry || !repAcceptedInspect.HistoryComplete ||
		repAcceptedInspect.NextAction != eventsrepair.NextDisposeAndReconcile {
		t.Fatalf("unexpected lost-puback inspect report: %+v", repAcceptedInspect)
	}
	diag := pgtest.DiagnosticReader(t, s.invAdmin, "outbox_invitations.sql")
	for _, query := range []string{
		"SELECT reason FROM app.publication_repair",
		"SELECT dependent_outcome FROM app.publication_repair",
		"SELECT errors FROM app.river_job",
		"SELECT args FROM app.river_job",
	} {
		_, err := diag.Exec(ctx, query)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("diagnostic access to %q = %v, want 42501", query, err)
		}
	}
	expect(t, diag, `SELECT job_state='discarded' AND attempt=1 FROM diagnostics.outbox_invitations
		WHERE job_id=$1 AND event_id=$2`, acceptedOb.jobID, acceptedOb.eventID)
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse already accepted", DependentOutcome: "mail subscriber pending",
	}, outboxrepair.ErrIneligible.Error())
	repAcceptedDispose := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "broker already holds sequence", DependentOutcome: "mail subscriber owns sequence",
	}, "")
	if repAcceptedDispose.NextAction != eventsrepair.NextDisposed || repAcceptedDispose.AcceptedSeq != wantAcceptedSeq {
		t.Fatalf("unexpected dispose report: %+v", repAcceptedDispose)
	}
	expect(t, diag, `SELECT count(*)=1 AND bool_and(job_id=$1 AND event_id=$2)
		FROM diagnostics.outbox_invitations`, missingOb.jobID, missingOb.eventID)
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "duplicate dispose", DependentOutcome: "already disposed",
	}, outboxrepair.ErrIneligible.Error())

	repMissingInspect := s.invokeRepair(t, s.cfgPath, validInspectMissing, "")
	if repMissingInspect.AcceptedSeq != 0 || !repMissingInspect.HistoryComplete || !repMissingInspect.EligibleForRetry ||
		repMissingInspect.NextAction != eventsrepair.NextRetryOrDispose {
		t.Fatalf("unexpected missing inspect report: %+v", repMissingInspect)
	}

	missingEvidence, err := outboxrepair.Inspect(ctx, s.recClient.JS, missingOb.pub)
	check(t, err)
	var streamCreated time.Time
	if !repMissingInspect.StreamCreatedAt.Equal(missingEvidence.Created) {
		t.Fatalf("reported creation time = %v, want %v", repMissingInspect.StreamCreatedAt, missingEvidence.Created)
	}
	check(t, s.invAdmin.QueryRow(ctx, "SELECT stream_created_at FROM app.publication_repair WHERE approval_id=$1", validInspectMissing.ID).Scan(&streamCreated))
	if !streamCreated.Equal(missingEvidence.Created.Truncate(time.Microsecond)) {
		t.Fatalf("journal creation time = %v, want %v", streamCreated, missingEvidence.Created)
	}
	interruptedConn, err := pgx.Connect(ctx, s.cluster.DSN("invitations_worker"))
	check(t, err)
	interruptedTx, err := interruptedConn.Begin(ctx)
	check(t, err)
	_, err = eventsrepair.Record(ctx, interruptedTx, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "interrupted before commit", DependentOutcome: "mail subscriber pending",
	}, missingEvidence)
	check(t, err)
	check(t, interruptedConn.Close(ctx))
	expect(t, s.invAdmin, `SELECT state='discarded' AND NOT EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='retry')
		FROM app.river_job WHERE id=$1`, missingOb.jobID)

	retryApproval := eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "verified absent from intact stream", DependentOutcome: "mail subscriber idle and duplicate-safe",
	}
	repRetry := s.invokeRepair(t, s.cfgPath, retryApproval, "")
	if repRetry.NextAction != eventsrepair.NextMonitorRelay || repRetry.EligibleForRetry || !repRetry.HistoryComplete || repRetry.AcceptedSeq != 0 {
		t.Fatalf("unexpected retry report: %+v", repRetry)
	}
	expect(t, s.invAdmin, `SELECT state='available' AND attempt=1 AND EXISTS (SELECT FROM app.publication_repair
		WHERE job_id=$1 AND approval_id=$2 AND action='retry') FROM app.river_job WHERE id=$1`, retryApproval.JobID, retryApproval.ID)
	s.invokeRepair(t, s.cfgPath, retryApproval, outboxrepair.ErrIneligible.Error())

	relayDone, relayErrFn, stopRelay := startBackground(t, ctx, func(relayCtx context.Context) error {
		return relayworker.Run(relayCtx, s.invWorkerPool, s.publisher.Publish)
	})
	awaitSQLOrDone(t, ctx, s.invAdmin, relayDone, relayErrFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' AND attempt=2 AND (metadata->'publication'->>'sequence')::bigint=$2
		FROM app.river_job WHERE id=$1`, missingOb.jobID, wantAcceptedSeq+1)
	check(t, stopRelay())
	expect(t, diag, "SELECT NOT EXISTS (SELECT FROM diagnostics.outbox_invitations)")

	invStream, err := s.recClient.JS.Stream(ctx, contract.Stream)
	check(t, err)
	raw1, err := invStream.GetMsg(ctx, wantAcceptedSeq)
	check(t, err)
	raw2, err := invStream.GetMsg(ctx, wantAcceptedSeq+1)
	check(t, err)
	if raw1.Header.Get("ce-id") != acceptedOb.eventID || raw2.Header.Get("ce-id") != missingOb.eventID {
		t.Fatalf("seq1=%q seq2=%q, want (%q, %q)",
			raw1.Header.Get("ce-id"), raw2.Header.Get("ce-id"), acceptedOb.eventID, missingOb.eventID)
	}
}

func (s *publicationRepairSuite) testConcurrentStreamGrowthRefusesInspection(t *testing.T) {
	ctx := t.Context()
	growOb := s.saveObligation(t, "grow@example.test")
	s.exhaustRelay(t, growOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, jetstream.ErrUnavailable
	})
	var grew atomic.Bool
	var publishErr error
	tracedJS, err := js.New(s.recClient.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, _ []byte) {
			if subject != "$JS.API.STREAM.MSG.GET.INVITATIONS" || !grew.CompareAndSwap(false, true) {
				return
			}
			extraMsg, encErr := contract.EncodeCreated(uuid.NewV7().String(), uuid.NewV7().String(), time.Now().UTC())
			if encErr != nil {
				publishErr = encErr
				return
			}
			_, publishErr = s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
				Subject: extraMsg.Subject, Header: extraMsg.Header, Data: extraMsg.Data,
			})
		},
	}))
	check(t, err)
	_, inspectErr := outboxrepair.Inspect(ctx, tracedJS, growOb.pub)
	check(t, publishErr)
	if !grew.Load() || !errors.Is(inspectErr, outboxrepair.ErrHistory) {
		t.Fatalf("Inspect during concurrent stream growth: grew=%v err=%v, want ErrHistory", grew.Load(), inspectErr)
	}
	expect(t, s.invAdmin, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, growOb.jobID)
}

func (s *publicationRepairSuite) testConfirmedMetadataBlocksRetry(t *testing.T) {
	ctx := t.Context()
	confirmedOb := s.saveObligation(t, "confirmed-meta@example.test")
	_, err := s.invAdmin.Exec(ctx, `UPDATE app.river_job
		SET state='discarded', attempt=1, attempted_at=now(), finalized_at=now(),
			metadata='{"publication":{"stream":"INVITATIONS","sequence":99,"duplicate":false}}'
		WHERE id=$1`, confirmedOb.jobID)
	check(t, err)
	rep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: confirmedOb.jobID, EventID: confirmedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect confirmed metadata",
	}, "")
	if !rep.ConfirmedMetadata || rep.EligibleForRetry || rep.NextAction != eventsrepair.NextDisposeAndReconcile {
		t.Fatalf("unexpected confirmed metadata inspect report: %+v", rep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: confirmedOb.jobID, EventID: confirmedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse confirmed metadata", DependentOutcome: "unknown",
	}, outboxrepair.ErrIneligible.Error())
}

func (s *publicationRepairSuite) testIncompleteHistoryPurgedPrefixAndRecreatedStream(t *testing.T) {
	ctx := t.Context()
	priorAccOb := s.saveObligation(t, "prior-accepted-purged@example.test")
	s.exhaustRelay(t, priorAccOb, func(work context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
		if _, err := s.publisher.Publish(work, dst, m); err != nil {
			return nil, err
		}
		return nil, jetstream.ErrUnconfirmed
	})
	priorAccInspect := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: priorAccOb.jobID, EventID: priorAccOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "record accepted sequence before purge",
	}, "")
	if priorAccInspect.AcceptedSeq == 0 || priorAccInspect.NextAction != eventsrepair.NextDisposeAndReconcile {
		t.Fatalf("expected prior accepted inspect before purge, got %+v", priorAccInspect)
	}

	purgeOb := s.saveObligation(t, "purged-history@example.test")
	s.exhaustRelay(t, purgeOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, jetstream.ErrUnavailable
	})

	adminStream, err := s.provisioner.JS.Stream(ctx, contract.Stream)
	check(t, err)
	if adminStream.CachedInfo().State.Msgs < 2 {
		extraMsg, err := contract.EncodeCreated(uuid.NewV7().String(), uuid.NewV7().String(), time.Now().UTC())
		check(t, err)
		_, err = s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
			Subject: extraMsg.Subject, Header: extraMsg.Header, Data: extraMsg.Data,
		})
		check(t, err)
	}
	check(t, adminStream.Purge(ctx, js.WithPurgeKeep(1)))

	prefixRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after prefix purge",
	}, "")
	if prefixRep.FirstSeq <= 1 || prefixRep.AcceptedSeq != 0 || prefixRep.HistoryComplete ||
		prefixRep.EligibleForRetry || prefixRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
		t.Fatalf("unexpected prefix-purged inspect report: %+v", prefixRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse retry on incomplete history", DependentOutcome: "unverified",
	}, outboxrepair.ErrHistory.Error())

	check(t, adminStream.Purge(ctx))
	afterPurgePriorRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: priorAccOb.jobID, EventID: priorAccOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect prior accepted after stream purge",
	}, "")
	if afterPurgePriorRep.AcceptedSeq != 0 || afterPurgePriorRep.HistoryComplete ||
		afterPurgePriorRep.EligibleForRetry || afterPurgePriorRep.NextAction != eventsrepair.NextDisposeAndReconcile {
		t.Fatalf("priorAccepted veto failed on inspect after purge: %+v", afterPurgePriorRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: priorAccOb.jobID, EventID: priorAccOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "priorAccepted must veto retry as ineligible", DependentOutcome: "already accepted before purge",
	}, outboxrepair.ErrIneligible.Error())
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: priorAccOb.jobID, EventID: priorAccOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "dispose prior accepted after purge", DependentOutcome: "reconciled",
	}, "")

	emptyPurgeRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after full purge",
	}, "")
	if emptyPurgeRep.FirstSeq <= emptyPurgeRep.LastSeq || emptyPurgeRep.HistoryComplete ||
		emptyPurgeRep.EligibleForRetry || emptyPurgeRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
		t.Fatalf("unexpected full-purged inspect report: %+v", emptyPurgeRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse retry after full purge", DependentOutcome: "unverified",
	}, outboxrepair.ErrHistory.Error())
	expect(t, s.invAdmin, `SELECT state='discarded' AND NOT EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='retry')
		FROM app.river_job WHERE id=$1`, purgeOb.jobID)
	dispRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "escalated and verified via mail archive", DependentOutcome: "manual investigation closed",
	}, "")
	if dispRep.NextAction != eventsrepair.NextDisposed || dispRep.HistoryComplete {
		t.Fatalf("unexpected dispose after incomplete history: %+v", dispRep)
	}

	recreatedOb := s.saveObligation(t, "recreated-stream@example.test")
	s.exhaustRelay(t, recreatedOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, jetstream.ErrUnavailable
	})
	neverAttemptedOb := s.saveObligation(t, "never-attempted-recreated@example.test")
	streamCfg := adminStream.CachedInfo().Config
	check(t, s.provisioner.JS.DeleteStream(ctx, contract.Stream))
	recreatedStream, err := s.provisioner.JS.CreateStream(ctx, streamCfg)
	check(t, err)
	streamCreatedAt := recreatedStream.CachedInfo().Created
	earlierThanStream := streamCreatedAt.Add(-time.Second).UTC()
	laterThanStream := streamCreatedAt.Add(time.Second).UTC()

	rescuedOb := s.saveObligation(t, "rescued-recreated@example.test")
	softStoppedOb := s.saveObligation(t, "soft-stopped-recreated@example.test")

	_, err = s.invAdmin.Exec(ctx, `UPDATE app.river_job
		SET created_at=$2, attempted_at=$2, finalized_at=$2
		WHERE id=$1`, recreatedOb.jobID, earlierThanStream)
	check(t, err)
	recreatedRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after stream recreation",
	}, "")
	if recreatedRep.FirstSeq != 0 || recreatedRep.LastSeq != 0 || recreatedRep.HistoryComplete ||
		recreatedRep.EligibleForRetry || recreatedRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
		t.Fatalf("recreated stream must report incomplete history: %+v", recreatedRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse retry on recreated stream", DependentOutcome: "unverified",
	}, outboxrepair.ErrHistory.Error())

	_, err = s.invAdmin.Exec(ctx, `UPDATE app.river_job
		SET state='discarded', attempt=2, max_attempts=2,
			created_at=$2, attempted_at=$2, finalized_at=$2,
			errors=ARRAY[jsonb_build_object('at', $3::text, 'attempt', 1, 'error', 'rescued')]
		WHERE id=$1`, rescuedOb.jobID, laterThanStream, earlierThanStream.Format(time.RFC3339Nano))
	check(t, err)
	expect(t, s.invAdmin, "SELECT created_at > $2 AND attempted_at > $2 FROM app.river_job WHERE id=$1", rescuedOb.jobID, streamCreatedAt)
	rescuedRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: rescuedOb.jobID, EventID: rescuedOb.eventID,
		State: "discarded", Attempt: 2, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "rescued multi-attempt across recreated stream",
	}, "")
	if rescuedRep.HistoryComplete || rescuedRep.EligibleForRetry || rescuedRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
		t.Fatalf("rescued job across recreated stream must report incomplete history: %+v", rescuedRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: rescuedOb.jobID, EventID: rescuedOb.eventID,
		State: "discarded", Attempt: 2, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse rescued job across recreated stream", DependentOutcome: "unverified",
	}, outboxrepair.ErrHistory.Error())

	_, err = s.invAdmin.Exec(ctx, `UPDATE app.river_job
		SET state='cancelled', attempt=0, created_at=$2, attempted_at=$3, finalized_at=$2
		WHERE id=$1`, softStoppedOb.jobID, laterThanStream, earlierThanStream)
	check(t, err)
	expect(t, s.invAdmin, "SELECT created_at > $2 AND attempted_at < $2 FROM app.river_job WHERE id=$1", softStoppedOb.jobID, streamCreatedAt)
	softRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: softStoppedOb.jobID, EventID: softStoppedOb.eventID,
		State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "soft-stopped attempt across recreated stream",
	}, "")
	if softRep.HistoryComplete || softRep.EligibleForRetry || softRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
		t.Fatalf("soft-stopped job across recreated stream must report incomplete history: %+v", softRep)
	}
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: softStoppedOb.jobID, EventID: softStoppedOb.eventID,
		State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse soft-stopped job across recreated stream", DependentOutcome: "unverified",
	}, outboxrepair.ErrHistory.Error())

	_, err = s.invAdmin.Exec(ctx, `UPDATE app.river_job
		SET state='cancelled', attempt=0, created_at=$2, attempted_at=NULL, finalized_at=$3
		WHERE id=$1`, neverAttemptedOb.jobID, earlierThanStream, laterThanStream)
	check(t, err)
	neverRep := s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: neverAttemptedOb.jobID, EventID: neverAttemptedOb.eventID,
		State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "cancelled before any attempt",
	}, "")
	if !neverRep.HistoryComplete || !neverRep.EligibleForRetry || neverRep.NextAction != eventsrepair.NextRetryOrDispose {
		t.Fatalf("never-attempted cancelled job should remain eligible on clean stream: %+v", neverRep)
	}
	dispose := eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: neverAttemptedOb.jobID, EventID: neverAttemptedOb.eventID,
		State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "invitation revoked", DependentOutcome: "no mail required",
	}
	disposed := s.invokeRepair(t, s.cfgPath, dispose, "")
	if disposed.NextAction != eventsrepair.NextDisposed || disposed.EligibleForRetry {
		t.Fatalf("disposed job still eligible: %+v", disposed)
	}
	expect(t, s.invAdmin, `SELECT state='cancelled' AND EXISTS (SELECT FROM app.publication_repair
		WHERE job_id=$1 AND approval_id=$2 AND action='dispose') FROM app.river_job WHERE id=$1`, dispose.JobID, dispose.ID)
	dispose.ID, dispose.Action = uuid.NewV7().String(), eventsrepair.ActionRetry
	s.invokeRepair(t, s.cfgPath, dispose, outboxrepair.ErrIneligible.Error())

	conflictMsg, err := contract.EncodeCreated(recreatedOb.eventID, uuid.NewV7().String(), time.Now().UTC())
	check(t, err)
	_, err = s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: conflictMsg.Subject, Header: conflictMsg.Header, Data: conflictMsg.Data,
	})
	check(t, err)
	s.invokeRepair(t, s.cfgPath, eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "conflicting stream content under event_id",
	}, outboxrepair.ErrHistory.Error())
}

func (s *publicationRepairSuite) testDatabaseErrorsDistinctFromIneligibleAndHistory(t *testing.T) {
	ctx := t.Context()
	dbErrOb := s.saveObligation(t, "db-err@example.test")
	_, err := s.invAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=1, attempted_at=now(), finalized_at=now() WHERE id=$1`, dbErrOb.jobID)
	check(t, err)
	dbErrEvidence, err := outboxrepair.Inspect(ctx, s.recClient.JS, dbErrOb.pub)
	check(t, err)
	a := eventsrepair.Approval{
		ID: uuid.NewV7().String(), JobID: dbErrOb.jobID, EventID: dbErrOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "db error classification", DependentOutcome: "none",
	}
	requireSQLState := func(t *testing.T, err error, code string) {
		t.Helper()
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		if !ok || pgErr.Code != code || errors.Is(err, outboxrepair.ErrIneligible) || errors.Is(err, outboxrepair.ErrHistory) {
			t.Fatalf("want SQLSTATE %s distinct from ineligible/history, got %v", code, err)
		}
	}

	t.Run("malformed_arguments", func(t *testing.T) {
		_, err := s.invAdmin.Exec(t.Context(), `UPDATE app.river_job SET args=jsonb_set(args, '{envelope_version}', '"unknown"') WHERE id=$1`, a.JobID)
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, err := s.invAdmin.Exec(cleanCtx, "UPDATE app.river_job SET args=$1 WHERE id=$2", dbErrOb.pub, a.JobID)
			check(t, err)
		}()
		tx, err := s.invWorkerPool.Begin(t.Context())
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			check(t, postgres.Rollback(cleanCtx, tx))
		}()
		if _, err := eventsrepair.Record(t.Context(), tx, a, dbErrEvidence); !errors.Is(err, outboxrepair.ErrIneligible) {
			t.Errorf("malformed locked job: %v, want ineligible", err)
		}
		s.invokeRepair(t, s.cfgPath, a, outboxrepair.ErrIneligible.Error())
		expect(t, s.invAdmin, "SELECT NOT EXISTS (SELECT FROM app.publication_repair WHERE approval_id=$1)", a.ID)
	})

	t.Run("missing_table", func(t *testing.T) {
		_, err := s.invAdmin.Exec(t.Context(), "ALTER TABLE app.publication_repair RENAME TO publication_repair_unavailable")
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, err := s.invAdmin.Exec(cleanCtx, "ALTER TABLE app.publication_repair_unavailable RENAME TO publication_repair")
			check(t, err)
		}()
		raw, err := json.Marshal(a)
		check(t, err)
		check(t, os.WriteFile(s.approvalPath, raw, 0o600))
		runCtx, runCancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer runCancel()
		_, err = eventsrepair.Run(runCtx, s.cfgPath)
		requireSQLState(t, err, pgerrcode.UndefinedTable)
		s.invokeRepair(t, s.cfgPath, a, "publication_repair_unavailable")
	})

	t.Run("conflicting_job_lock", func(t *testing.T) {
		holder, err := s.invAdmin.Begin(t.Context())
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			check(t, postgres.Rollback(cleanCtx, holder))
		}()
		_, err = holder.Exec(t.Context(), "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", dbErrOb.jobID)
		check(t, err)
		tx, err := s.invWorkerPool.Begin(t.Context())
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			check(t, postgres.Rollback(cleanCtx, tx))
		}()
		_, err = eventsrepair.Record(t.Context(), tx, a, dbErrEvidence)
		requireSQLState(t, err, pgerrcode.LockNotAvailable)
	})

	t.Run("closed_transaction", func(t *testing.T) {
		tx, err := s.invWorkerPool.Begin(t.Context())
		check(t, err)
		check(t, tx.Rollback(t.Context()))
		_, err = eventsrepair.Record(t.Context(), tx, a, dbErrEvidence)
		if !errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, outboxrepair.ErrIneligible) || errors.Is(err, outboxrepair.ErrHistory) {
			t.Fatalf("closed tx got %v, want pgx.ErrTxClosed", err)
		}
	})

	t.Run("commit_unknown_after_durable_insert", func(t *testing.T) {
		subCtx := t.Context()
		commitOb := s.saveObligation(t, "commit-unknown-repair@example.test")
		_, err := s.invAdmin.Exec(subCtx, `UPDATE app.river_job SET state='discarded', attempt=1, attempted_at=now(), finalized_at=now() WHERE id=$1`, commitOb.jobID)
		check(t, err)
		commitApproval := eventsrepair.Approval{
			ID: uuid.NewV7().String(), JobID: commitOb.jobID, EventID: commitOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
			Reason: "dispose with dropped commit reply", DependentOutcome: "manually reconciled",
		}
		gate := s.cluster.Gate(t, "invitations_worker")
		gateCfgPath := writeJSONFile(t, t.TempDir(), "repair-gate.json", eventsrepair.Config{
			Postgres:     gate.Config,
			JetStream:    s.brokerSrv.Config(broker.Recovery),
			Operator:     "ops-invitations",
			ApprovalFile: s.approvalPath,
		})
		rawApp, err := json.Marshal(commitApproval)
		check(t, err)
		check(t, os.WriteFile(s.approvalPath, rawApp, 0o600))

		_, err = s.invAdmin.Exec(subCtx, `CREATE FUNCTION app.pause_repair_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.approval_id = '`+commitApproval.ID+`'::uuid THEN
				PERFORM pg_advisory_xact_lock(782);
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER pause_repair_commit AFTER INSERT ON app.publication_repair
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.pause_repair_commit();`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = s.invAdmin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS pause_repair_commit ON app.publication_repair; DROP FUNCTION IF EXISTS app.pause_repair_commit()")
		})

		_, err = s.invAdmin.Exec(subCtx, "SELECT pg_advisory_lock(782)")
		check(t, err)
		unlock := sync.OnceFunc(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = s.invAdmin.Exec(cleanCtx, "SELECT pg_advisory_unlock(782)")
		})

		proc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.repairBin, "-f", gateCfgPath)
		defer func() {
			gate.Drop()
			unlock()
		}()

		awaitSQLOrDone(t, subCtx, s.invAdmin, proc.Done(), proc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objsubid=1 AND objid=782::oid
		)`)
		gate.Hold()
		unlock()
		gate.Wait(t)
		gate.Drop()

		waitCtx, waitCancel := context.WithTimeout(subCtx, 10*time.Second)
		defer waitCancel()
		if runErr := proc.WaitContext(waitCtx); runErr == nil || proc.Stdout() != "" || strings.TrimSpace(proc.Stderr()) != "publication_repair_commit_unknown" {
			t.Fatalf("commit-unknown binary = (err=%v stdout=%q stderr=%q), want publication_repair_commit_unknown", runErr, proc.Stdout(), proc.Stderr())
		}
		expect(t, s.invAdmin, `SELECT EXISTS (SELECT FROM app.publication_repair WHERE approval_id=$1 AND job_id=$2 AND action='dispose')`, commitApproval.ID, commitOb.jobID)
		s.invokeRepair(t, s.cfgPath, commitApproval, outboxrepair.ErrIneligible.Error())
	})
}

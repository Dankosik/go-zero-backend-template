package svc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func TestCanceledReplayPreservesUnresolvedReceipt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := mapError(ctx, idempotency.ErrUnresolved); !errors.Is(got.Err, idempotency.ErrUnresolved) || got.Outcome != "outcome_unknown" {
		t.Fatalf("unresolved receipt after cancellation = %+v", got)
	}
}

func assertRedactedSourceError(t *testing.T, err error, forbidden ...string) {
	t.Helper()
	rendered := []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil {
		rendered = append(rendered, pg.Error(), pg.Message, pg.Detail, pg.Hint, pg.SchemaName, pg.TableName, pg.ColumnName, pg.ConstraintName)
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		t.Fatalf("source failure exposed raw *pgconn.ConnectError: %#v", err)
	}
	for _, text := range rendered {
		for _, needle := range forbidden {
			if strings.Contains(text, needle) {
				t.Fatalf("source failure leaked %q in %q", needle, text)
			}
		}
	}
}

func TestSourceFailurePreservesSQLSTATEAndRedacts(t *testing.T) {
	const (
		teamID  = "10000000-0000-4000-8000-000000000001"
		actorID = "20000000-0000-4000-8000-000000000002"
		invID   = "30000000-0000-4000-8000-000000000003"
	)
	actor := Actor{TenantID: teamID, PrincipalID: actorID}
	runAuthorize := func(ctx context.Context, scanErr error) error {
		return authorizeReplay(ctx, &stubQuerier{row: stubRow{scanFn: func(...any) error {
			return scanErr
		}}}, actor, CreateInvitation, invID)
	}

	t.Run("query_canceled_57014", func(t *testing.T) {
		pgErr := &pgconn.PgError{
			Code:       pgerrcode.QueryCanceled,
			Message:    "secret statement timeout on app.team_members",
			Detail:     "secret detail",
			SchemaName: "app",
			TableName:  "team_members",
		}
		err := runAuthorize(t.Context(), pgErr)
		if !errors.Is(err, ErrSourceTimeout) || !errors.Is(err, ErrDependencyTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("57014 returned %v, want ErrSourceTimeout without DeadlineExceeded", err)
		}
		assertRedactedSourceError(t, err, "secret", "team_members")
		res := mapError(t.Context(), err)
		if res.Outcome != "timeout" || res.Cause != pgerrcode.QueryCanceled || !errors.Is(res.Err, ErrSourceTimeout) {
			t.Fatalf("mapError(57014) = %+v, want timeout/57014/ErrSourceTimeout", res)
		}
	})

	t.Run("pgconn_timeout", func(t *testing.T) {
		cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/secret_db?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			return nil, os.ErrDeadlineExceeded
		}
		_, timeout := pgconn.ConnectConfig(t.Context(), cfg)
		if !pgconn.Timeout(timeout) || errors.Is(timeout, context.DeadlineExceeded) {
			t.Fatalf("expected driver timeout independent of caller deadline, got %v", timeout)
		}
		err = runAuthorize(t.Context(), timeout)
		if !errors.Is(err, ErrSourceTimeout) || !errors.Is(err, ErrDependencyTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pgconn.Timeout returned %v, want ErrSourceTimeout without DeadlineExceeded", err)
		}
		assertRedactedSourceError(t, err, "secret_db", "127.0.0.1")
		res := mapError(t.Context(), err)
		if res.Outcome != "timeout" || res.Cause != "deadline" || !errors.Is(res.Err, ErrSourceTimeout) {
			t.Fatalf("mapError(pgconn timeout) = %+v, want timeout/deadline/ErrSourceTimeout", res)
		}
	})

	t.Run("pgconn_connect_unavailable_scrubbed", func(t *testing.T) {
		cfg, err := pgconn.ParseConfig("postgres://user:supersecret@127.0.0.1/secret_db?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("connection refused on secret_host")
		}
		_, connErr := pgconn.ConnectConfig(t.Context(), cfg)
		err = runAuthorize(t.Context(), connErr)
		if !errors.Is(err, ErrSourceUnavailable) || !errors.Is(err, ErrDependencyUnavailable) {
			t.Fatalf("connect error returned %v, want ErrSourceUnavailable", err)
		}
		assertRedactedSourceError(t, err, "supersecret", "secret_db", "secret_host", "127.0.0.1")
		res := mapError(t.Context(), err)
		if res.Outcome != "unavailable" || res.Cause != "connection" || !errors.Is(res.Err, ErrSourceUnavailable) {
			t.Fatalf("mapError(connect error) = %+v, want unavailable/connection/ErrSourceUnavailable", res)
		}
	})

	t.Run("deadline_exceeded_context", func(t *testing.T) {
		expired, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
		defer cancel()
		err := runAuthorize(expired, pgconn.ErrConnClosed)
		if !errors.Is(err, ErrSourceTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired ctx returned %v, want ErrSourceTimeout and DeadlineExceeded", err)
		}
		res := mapError(expired, err)
		if res.Outcome != "timeout" || res.Cause != "deadline" ||
			!errors.Is(res.Err, ErrSourceTimeout) || !errors.Is(res.Err, context.DeadlineExceeded) {
			t.Fatalf("mapError(expired ctx) = %+v, want timeout/deadline/ErrSourceTimeout+DeadlineExceeded", res)
		}
	})

	t.Run("sqlstate_unavailable_preserved", func(t *testing.T) {
		for _, code := range []string{pgerrcode.LockNotAvailable, pgerrcode.InsufficientPrivilege} {
			pgErr := &pgconn.PgError{
				Code:       code,
				Message:    "secret detail on app.invitations",
				SchemaName: "app",
				TableName:  "invitations",
			}
			err := runAuthorize(t.Context(), pgErr)
			if !errors.Is(err, ErrSourceUnavailable) || !errors.Is(err, ErrDependencyUnavailable) || errors.Is(err, ErrSourceTimeout) {
				t.Fatalf("%s returned %v, want ErrSourceUnavailable only", code, err)
			}
			assertRedactedSourceError(t, err, "secret", "invitations")
			if kind, cause := postgres.Classify(t.Context(), err); kind != postgres.Unavailable || cause != code {
				t.Fatalf("Classify(%s) = (%v, %q), want (Unavailable, %q)", code, kind, cause, code)
			}
			res := mapError(t.Context(), err)
			if res.Outcome != "unavailable" || res.Cause != code || !errors.Is(res.Err, ErrSourceUnavailable) {
				t.Fatalf("mapError(%s) = %+v, want unavailable/%s/ErrSourceUnavailable", code, res, code)
			}
		}
	})

	t.Run("canceled_context_not_source_unavailable", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		err := runAuthorize(canceled, &pgconn.PgError{Code: pgerrcode.QueryCanceled, Message: "secret"})
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrSourceUnavailable) || errors.Is(err, ErrSourceTimeout) {
			t.Fatalf("canceled ctx returned %v, want context.Canceled only", err)
		}
	})

	t.Run("unclassified_source_failure", func(t *testing.T) {
		rawErr := errors.New("secret raw failure")
		err := runAuthorize(t.Context(), rawErr)
		if !errors.Is(err, ErrSourceUnavailable) || errors.Is(err, rawErr) {
			t.Fatalf("raw failure returned %v, want ErrSourceUnavailable without raw cause", err)
		}
		assertRedactedSourceError(t, err, "secret")
		res := mapError(t.Context(), err)
		if res.Outcome != "unavailable" || res.Cause != "source" || !errors.Is(res.Err, ErrSourceUnavailable) {
			t.Fatalf("mapError(raw source failure) = %+v, want unavailable/source/ErrSourceUnavailable", res)
		}
	})

	t.Run("non_source_db_errors_stay_distinct", func(t *testing.T) {
		unavail := mapError(t.Context(), &pgconn.PgError{Code: pgerrcode.LockNotAvailable})
		if unavail.Outcome != "unavailable" || unavail.Cause != pgerrcode.LockNotAvailable ||
			!errors.Is(unavail.Err, ErrDependencyUnavailable) || errors.Is(unavail.Err, ErrSourceUnavailable) {
			t.Fatalf("non-source 55P03 = %+v", unavail)
		}
		timeout := mapError(t.Context(), &pgconn.PgError{Code: pgerrcode.QueryCanceled})
		if timeout.Outcome != "timeout" || timeout.Cause != pgerrcode.QueryCanceled ||
			!errors.Is(timeout.Err, ErrDependencyTimeout) || errors.Is(timeout.Err, ErrSourceTimeout) {
			t.Fatalf("non-source 57014 = %+v", timeout)
		}
		missing := mapError(t.Context(), pgx.ErrNoRows)
		if missing.Outcome != "not_found" || missing.Cause != "not_found" || !errors.Is(missing.Err, ErrNotFound) {
			t.Fatalf("pgx.ErrNoRows = %+v", missing)
		}
	})
}

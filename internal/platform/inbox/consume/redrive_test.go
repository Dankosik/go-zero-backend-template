package inbox

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type stubTx struct {
	pgx.Tx
	queryRow func(ctx context.Context, sql string, args ...any) pgx.Row
	exec     func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *stubTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

func (s *stubTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

type stubRow struct {
	scan func(dest ...any) error
}

func (r stubRow) Scan(dest ...any) error { return r.scan(dest...) }

func TestRedriveTxValidationAndClosedStates(t *testing.T) {
	noopApply := func(context.Context, pgx.Tx, Delivery) error { return nil }
	id := uuid.NewV7()

	if err := RedriveTx(t.Context(), &stubTx{}, uuid.Nil(), noopApply); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil uuid returned %v, want ErrConfig", err)
	}
	if err := RedriveTx(t.Context(), &stubTx{}, id, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil apply returned %v, want ErrConfig", err)
	}
	if err := RedriveTx(t.Context(), nil, id, noopApply); !errors.Is(err, ErrAccess) {
		t.Fatalf("nil tx returned %v, want ErrAccess", err)
	}

	t.Run("not_found", func(t *testing.T) {
		tx := &stubTx{
			queryRow: func(context.Context, string, ...any) pgx.Row {
				return stubRow{scan: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		if err := RedriveTx(t.Context(), tx, id, noopApply); !errors.Is(err, ErrQuarantineNotFound) {
			t.Fatalf("missing row returned %v, want ErrQuarantineNotFound", err)
		}
	})

	for _, closedState := range []string{"resolved_redriven", "resolved_discarded", "unknown"} {
		t.Run("closed_"+closedState, func(t *testing.T) {
			called := false
			tx := &stubTx{
				queryRow: func(context.Context, string, ...any) pgx.Row {
					return stubRow{scan: func(dest ...any) error {
						vals := []any{"audit", "ORDERS", "g1", uint64(1), "orders.drafted.v1", []byte(nil), []byte(nil), "", "", closedState}
						for i, v := range vals {
							switch dst := dest[i].(type) {
							case *string:
								if s, ok := v.(string); ok {
									*dst = s
								}
							case *uint64:
								if n, ok := v.(uint64); ok {
									*dst = n
								}
							case *[]byte:
								if b, ok := v.([]byte); ok {
									*dst = b
								}
							}
						}
						return nil
					}}
				},
			}
			err := RedriveTx(t.Context(), tx, id, func(context.Context, pgx.Tx, Delivery) error {
				called = true
				return nil
			})
			if !errors.Is(err, ErrQuarantineClosed) || called {
				t.Fatalf("closed state %s returned err=%v called=%t, want ErrQuarantineClosed/false", closedState, err, called)
			}
		})
	}
}

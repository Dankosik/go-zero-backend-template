package projection

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/runtime/correlation"
)

type stubConsumer struct {
	js.Consumer
	info *js.ConsumerInfo
}

func (s stubConsumer) CachedInfo() *js.ConsumerInfo { return s.info }

func TestNewRejectsNilPool(t *testing.T) {
	store, err := New(nil)
	if store != nil || !errors.Is(err, inbox.ErrConfig) {
		t.Fatalf("New(nil) = (%v, %v), want (nil, ErrConfig)", store, err)
	}
}

func TestRunValidatesInputsBeforeStarting(t *testing.T) {
	validStore, err := New(&pgxpool.Pool{})
	if err != nil {
		t.Fatal(err)
	}
	validConsumer := stubConsumer{
		info: &js.ConsumerInfo{
			Config: js.ConsumerConfig{
				MaxDeliver:         3,
				MaxRequestMaxBytes: 1024,
				MaxRequestExpires:  time.Second,
			},
		},
	}

	for _, tc := range []struct {
		name       string
		store      *Store
		consumer   js.Consumer
		logical    string
		generation string
	}{
		{"nil_store", nil, validConsumer, "projection.orders", "gen1"},
		{"nil_pool", &Store{inserter: validStore.inserter}, validConsumer, "projection.orders", "gen1"},
		{"nil_inserter", &Store{pool: &pgxpool.Pool{}}, validConsumer, "projection.orders", "gen1"},
		{"nil_consumer", validStore, nil, "projection.orders", "gen1"},
		{"missing_consumer_info", validStore, stubConsumer{}, "projection.orders", "gen1"},
		{"invalid_consumer_limits", validStore, stubConsumer{info: &js.ConsumerInfo{}}, "projection.orders", "gen1"},
		{"empty_logical", validStore, validConsumer, "", "gen1"},
		{"padded_logical", validStore, validConsumer, " projection.orders", "gen1"},
		{"empty_generation", validStore, validConsumer, "projection.orders", ""},
		{"padded_generation", validStore, validConsumer, "projection.orders", "gen1 "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.store.Run(t.Context(), tc.consumer, tc.logical, tc.generation); !errors.Is(err, inbox.ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", tc.name, err)
			}
		})
	}
}

func TestRepairLoopShutdownSuppression(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"query_canceled_57014", &pgconn.PgError{Code: pgerrcode.QueryCanceled}},
		{"admin_shutdown", &pgconn.PgError{Code: pgerrcode.AdminShutdown}},
		{"conn_closed", pgconn.ErrConnClosed},
		{"work_deadline_exceeded", context.DeadlineExceeded},
	} {
		t.Run("suppresses_"+tc.name+"_during_shutdown", func(t *testing.T) {
			var logs bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(correlation.NewLogger(&logs))
			t.Cleanup(func() { slog.SetDefault(prev) })
			ctx, cancel := context.WithCancel(t.Context())
			calls := 0
			err := repairLoopWith(ctx, func(context.Context) (bool, error) {
				calls++
				cancel()
				return false, tc.err
			})
			if err != nil {
				t.Fatalf("repairLoopWith(%s) = %v, want nil", tc.name, err)
			}
			if calls != 1 {
				t.Fatalf("calls = %d, want 1", calls)
			}
			if strings.Contains(logs.String(), "projection_repair_retry") {
				t.Fatalf("spurious projection_repair_retry logged during shutdown:\n%s", logs.String())
			}
		})
	}

	t.Run("logs_and_retries_57014_when_running", func(t *testing.T) {
		var logs bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(correlation.NewLogger(&logs))
		t.Cleanup(func() { slog.SetDefault(prev) })
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := repairLoopWith(ctx, func(context.Context) (bool, error) {
			calls++
			if calls == 1 {
				return true, &pgconn.PgError{Code: pgerrcode.QueryCanceled}
			}
			cancel()
			return false, ctx.Err()
		})
		if err != nil {
			t.Fatalf("repairLoopWith retry = %v, want nil", err)
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
		if !strings.Contains(logs.String(), "projection_repair_retry") {
			t.Fatalf("expected projection_repair_retry log during active retry:\n%s", logs.String())
		}
	})
}

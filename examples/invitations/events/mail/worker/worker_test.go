package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mailsource "example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime"
)

type stubSource func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error)

func (f stubSource) GetInvitationMailData(ctx context.Context, req *invmailv1.GetInvitationMailDataRequest, opts ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
	return f(ctx, req, opts...)
}

func TestPrepareRemoteOutcomes(t *testing.T) {
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	delivery := mailworker.Delivery{
		ID:              "019ff8c0-7248-795e-8260-53bec31e66aa",
		DeliveryKey:     "invitation:" + invID,
		SourceKind:      "invitation",
		SourceID:        invID,
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}

	got, err := mailsource.Prepare(t.Context(), stubSource(func(_ context.Context, req *invmailv1.GetInvitationMailDataRequest, _ ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		if req.GetInvitationId() != invID {
			t.Fatalf("unexpected invitation_id %q", req.GetInvitationId())
		}
		return &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil
	}), delivery)
	if err != nil || !got.Eligible || got.To != "colleague@example.test" ||
		!strings.Contains(got.Text, invID) || !strings.Contains(got.HTML, "<code>"+invID+"</code>") {
		t.Fatalf("active prepare = (%+v, %v)", got, err)
	}

	for _, tc := range []struct {
		name   string
		reply  *invmailv1.GetInvitationMailDataResponse
		rpcErr error
		reason string
	}{
		{
			name: "revoked",
			reply: &invmailv1.GetInvitationMailDataResponse{
				InvitationId: new(invID),
				Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED.Enum(),
			},
			reason: "revoked",
		},
		{
			name: "expired",
			reply: &invmailv1.GetInvitationMailDataResponse{
				InvitationId: new(invID),
				Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_EXPIRED.Enum(),
			},
			reason: "expired",
		},
		{
			name:   "not_found",
			rpcErr: status.Error(codes.NotFound, "not_found"),
			reason: "not_found",
		},
	} {
		t.Run("cancel/"+tc.name, func(t *testing.T) {
			p, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
				return tc.reply, tc.rpcErr
			}), delivery)
			if err != nil || p.Eligible || p.RetryErr != nil || p.CancelReason != tc.reason {
				t.Fatalf("%s: got (%+v, %v), want Cancel(%q)", tc.name, p, err, tc.reason)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		reply  *invmailv1.GetInvitationMailDataResponse
		rpcErr error
	}{
		{"unavailable", nil, status.Error(codes.Unavailable, "unavailable")},
		{"deadline", nil, status.Error(codes.DeadlineExceeded, "timeout")},
		{"remote_canceled_while_live", nil, status.Error(codes.Canceled, "remote canceled")},
		{"permission_denied", nil, status.Error(codes.PermissionDenied, "forbidden")},
		{"mismatched_id", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new("019ff8c0-7248-795e-8260-53bec31e66a2"),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil},
		{"active_without_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId: new(invID),
			Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
		}, nil},
		{"active_blank_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("   "),
		}, nil},
		{"active_malformed_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("not-an-email"),
		}, nil},
		{"active_display_name_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("Alice <colleague@example.test>"),
		}, nil},
		{"active_padded_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new(" colleague@example.test "),
		}, nil},
		{"unspecified_status", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_UNSPECIFIED.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil},
	} {
		t.Run("retry/"+tc.name, func(t *testing.T) {
			p, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
				return tc.reply, tc.rpcErr
			}), delivery)
			if err != nil || !errors.Is(p.RetryErr, mailworker.ErrSourceUnavailable) {
				t.Fatalf("%s: got (%+v, %v), want Retry(ErrSourceUnavailable)", tc.name, p, err)
			}
		})
	}

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := mailsource.Prepare(canceledCtx, stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		return nil, status.Error(codes.Canceled, "canceled")
	}), delivery); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown cancel returned %v, want context.Canceled", err)
	}

	badTemplate := delivery
	badTemplate.TemplateVersion = 99
	if _, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		return &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil
	}), badTemplate); !errors.Is(err, mailtemplate.ErrUnknown) {
		t.Fatalf("unknown template version returned %v, want ErrUnknown", err)
	}
}

func TestWorkerConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("../cmd/worker/worker.yaml", &cfg); err != nil {
		t.Fatalf("worker.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "mail" || cfg.Postgres.User != "mail_worker" ||
		cfg.Source.ServerName != "invitations-mail.backend.internal" || cfg.Source.TimeoutMillis != 1500 {
		t.Fatalf("unexpected worker.yaml config: %+v", cfg)
	}
}

func TestRunWithConfigRejectsInvalidTimeoutBudgetAsErrConfig(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "api_key")
	if err := os.WriteFile(keyFile, []byte("re_test_key"), 0o600); err != nil {
		t.Fatal(err)
	}
	baseMail := resend.Config{
		BaseURL:              "https://api.resend.com",
		AccountID:            "acct-1",
		APIKeyFile:           keyFile,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 5000,
	}
	for _, tc := range []struct {
		name          string
		sourceMillis  int64
		requestMillis int64
	}{
		{"below_min", 99, 5000},
		{"above_prepare_max", 4000, 2000},
		{"combined_over_budget", 3000, 6000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mailCfg := baseMail
			mailCfg.RequestTimeoutMillis = tc.requestMillis
			cfg := Config{
				Mail: mailCfg,
				Source: SourceConfig{
					Target:        "127.0.0.1:9091",
					ServerName:    "invitations-mail.test",
					TimeoutMillis: tc.sourceMillis,
				},
			}
			if err := RunWithConfig(t.Context(), &pgxpool.Pool{}, cfg); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("%s: got %v, want jobs.ErrConfig", tc.name, err)
			}
		})
	}
}

func TestRunValidatesBeforeDBAndPropagatesStartupCancel(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "api_key")
	if err := os.WriteFile(keyFile, []byte("re_test_key"), 0o600); err != nil {
		t.Fatal(err)
	}
	transport, err := resend.New(resend.Config{
		BaseURL:              "https://api.resend.com",
		AccountID:            "acct-1",
		APIKeyFile:           keyFile,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()

	src := stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		return nil, errors.New("unexpected source call")
	})
	var connects atomic.Int32
	noTouchCfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/mail?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	noTouchCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		connects.Add(1)
		return errors.New("unexpected connect")
	}
	noTouchPool, err := pgxpool.NewWithConfig(t.Context(), noTouchCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer noTouchPool.Close()

	for _, tc := range []struct {
		name           string
		pool           *pgxpool.Pool
		transport      mailworker.Transport
		source         invmailv1.InvitationsMailServiceClient
		maxWorkers     int
		prepareTimeout time.Duration
		sendTimeout    time.Duration
	}{
		{"nil_pool", nil, transport, src, 1, time.Second, 2 * time.Second},
		{"nil_source", noTouchPool, transport, nil, 1, time.Second, 2 * time.Second},
		{"negative_workers", noTouchPool, transport, src, -1, time.Second, 2 * time.Second},
		{"nil_transport", noTouchPool, nil, src, 1, time.Second, 2 * time.Second},
		{"negative_prepare_timeout", noTouchPool, transport, src, 1, -time.Second, 2 * time.Second},
		{"over_budget_timeouts", noTouchPool, transport, src, 1, 3 * time.Second, 6 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := connects.Load()
			if err := Run(t.Context(), tc.pool, tc.transport, tc.source, tc.maxWorkers, tc.prepareTimeout, tc.sendTimeout); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s: got %v, want jobs.ErrRegistry", tc.name, err)
			}
			if connects.Load() != before {
				t.Fatalf("%s: touched database %d times before validating", tc.name, connects.Load()-before)
			}
		})
	}

	t.Run("precanceled_before_db", func(t *testing.T) {
		before := connects.Load()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := Run(ctx, noTouchPool, transport, src, 1, time.Second, 2*time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("precanceled Run = %v, want context.Canceled", err)
		}
		if connects.Load() != before {
			t.Fatalf("precanceled Run touched database %d times", connects.Load()-before)
		}
	})

	t.Run("canceled_during_access_check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cancelCfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/mail?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cancelCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
			cancel()
			return context.Canceled
		}
		cancelPool, err := pgxpool.NewWithConfig(t.Context(), cancelCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer cancelPool.Close()
		if err := Run(ctx, cancelPool, transport, src, 1, time.Second, 2*time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled startup access Run = %v, want context.Canceled", err)
		}
	})
}

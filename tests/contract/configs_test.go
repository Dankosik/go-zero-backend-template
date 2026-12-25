package contract_test

import (
	"path/filepath"
	"testing"

	mailworker "example.com/backend/examples/invitations/events/mail/worker"
	invrepair "example.com/backend/examples/invitations/events/repair"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime"
)

func TestCheckedInExampleYAMLConfigsDecode(t *testing.T) {
	root := filepath.Join("..", "..")
	localCases := []struct {
		rel    string
		decode func(path string) error
	}{
		{
			rel: "examples/rpc/catalog/etc/catalog.yaml",
			decode: func(path string) error {
				var c local.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/booking/jobs/cmd/worker/worker.yaml",
			decode: func(path string) error {
				var c resendworker.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/jobs/cmd/worker/worker.yaml",
			decode: func(path string) error {
				var c resendworker.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/cmd/worker/worker.yaml",
			decode: func(path string) error {
				var c relay.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/cmd/mail-source/source.yaml",
			decode: func(path string) error {
				var c mailserver.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/cmd/publication-repair/repair.yaml",
			decode: func(path string) error {
				var c invrepair.Config
				return recovery.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/mail/cmd/worker/worker.yaml",
			decode: func(path string) error {
				var c mailworker.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/mail/cmd/subscriber/subscriber.yaml",
			decode: func(path string) error {
				var c runner.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/invitations/events/mail/cmd/inbox-reconcile/reconcile.yaml",
			decode: func(path string) error {
				var c reconcile.CommandConfig
				return recovery.Load(path, &c)
			},
		},
		{
			rel: "examples/inventory/events/cmd/subscriber/subscriber.yaml",
			decode: func(path string) error {
				var c runner.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/payments/events/cmd/relay/relay.yaml",
			decode: func(path string) error {
				var c relay.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/messaging/orders/etc/orders-jobs.yaml",
			decode: func(path string) error {
				var c jobs.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/messaging/orders/etc/orders-worker.yaml",
			decode: func(path string) error {
				var c relay.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/messaging/audit/etc/audit.yaml",
			decode: func(path string) error {
				var c runner.Config
				return local.Load(path, &c)
			},
		},
		{
			rel: "examples/messaging/audit/etc/audit-reconcile.yaml",
			decode: func(path string) error {
				var c reconcile.CommandConfig
				return recovery.Load(path, &c)
			},
		},
	}
	for _, tc := range localCases {
		t.Run(tc.rel, func(t *testing.T) {
			if err := tc.decode(filepath.Join(root, tc.rel)); err != nil {
				t.Fatalf("load %s: %v", tc.rel, err)
			}
		})
	}
}

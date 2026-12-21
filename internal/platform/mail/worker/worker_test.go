package mailworker_test

import (
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/jobs"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

func TestWorkerValidationAndHashStability(t *testing.T) {
	if err := (&mailworker.Worker{}).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty worker returned %v, want ErrRegistry", err)
	}
	const deliveryID = "30000000-0000-4000-8000-000000000001"
	req := mailworker.ProviderRequest{
		IdempotencyKey: deliveryID,
		To:             "guest@example.test",
		Subject:        "Subject",
		Text:           "Plain",
		HTML:           "<p>Plain</p>",
		ReferenceID:    deliveryID,
		TemplateTag:    "invitation_v1",
	}
	h1 := mailworker.RequestHash(req)
	h2 := mailworker.RequestHash(req)
	if h1 != h2 {
		t.Fatal("request hash is not deterministic")
	}
	req.HTML = "<p>Changed</p>"
	if mailworker.RequestHash(req) == h1 {
		t.Fatal("request hash did not change on body edit")
	}
	w := &mailworker.Worker{SendTimeout: 10 * time.Second}
	if err := w.ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("excessive send timeout returned %v, want ErrRegistry", err)
	}
}

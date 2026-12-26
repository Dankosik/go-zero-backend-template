package mailmigrate_test

import (
	"slices"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestAppProducerPlan(t *testing.T) {
	base := migrate.Input{FS: fstest.MapFS{
		"00001_orders.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	extra := migrate.Input{FS: fstest.MapFS{
		"00002_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;")},
	}}
	opts := mailmigrate.AppProducer("orders", base, extra)
	plan, err := opts.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Owner != "orders" || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(plan.Files, []string{"00001_orders.sql", "00002_river.sql"}) {
		t.Fatalf("unexpected mail migration plan for %q: %+v", opts.Owner, plan)
	}
}

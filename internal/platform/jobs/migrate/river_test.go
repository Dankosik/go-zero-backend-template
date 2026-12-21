package migrate_test

import (
	"encoding/json/v2"
	"testing"

	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestReleaseRejectsChangesToRiverInputs(t *testing.T) {
	options := migrate.Options{Roles: []string{"app", "worker"}, River: jobsmigrate.River{}}
	p, err := options.Plan()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*migrate.Profile){
		"line":      func(p *migrate.Profile) { p.River.Line = "other" },
		"module":    func(p *migrate.Profile) { p.River.Module = "v0.51.1" },
		"downgrade": func(p *migrate.Profile) { p.River.Target-- },
		"file":      func(p *migrate.Profile) { p.River.Files[0].SHA256 = p.River.Files[1].SHA256 },
		"order":     func(p *migrate.Profile) { p.River.Files[0], p.River.Files[1] = p.River.Files[1], p.River.Files[0] },
		"worker":    func(p *migrate.Profile) { p.Roles = []string{"app"} },
		"app":       func(p *migrate.Profile) { p.Roles = []string{"worker"} },
		"disabled":  func(p *migrate.Profile) { p.River = nil },
	} {
		t.Run(name, func(t *testing.T) {
			var m migrate.Profile
			if json.Unmarshal(data, &m, json.RejectUnknownMembers(true)) != nil || !m.Equal(p) {
				t.Fatal("declared manifest refused")
			}
			change(&m)
			if m.Equal(p) {
				t.Fatal("altered manifest accepted")
			}
		})
	}
}

func TestRiverRequiresWorker(t *testing.T) {
	o := migrate.Options{Roles: []string{"app"}, River: jobsmigrate.River{}}
	if _, err := o.Plan(); err == nil {
		t.Fatal("accepted River without a worker")
	}
}

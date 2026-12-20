package main

import (
	"encoding/json/v2"
	"testing"
)

func TestReleaseRejectsChangesToRiverInputs(t *testing.T) {
	p, err := releaseProfile([]string{"app", "worker"}, true)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(manifest{Profile: p})
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Profile){
		"line":      func(p *Profile) { p.River.Line = "other" },
		"module":    func(p *Profile) { p.River.Module = "v0.51.1" },
		"downgrade": func(p *Profile) { p.River.Target-- },
		"file":      func(p *Profile) { p.River.Files[0].SHA256 = digest([]byte("other")) },
		"order":     func(p *Profile) { p.River.Files[0], p.River.Files[1] = p.River.Files[1], p.River.Files[0] },
		"worker":    func(p *Profile) { p.Roles = []string{"app"} },
	} {
		t.Run(name, func(t *testing.T) {
			var m manifest
			if json.Unmarshal(data, &m, json.RejectUnknownMembers(true)) != nil || !m.valid() {
				t.Fatal("declared manifest refused")
			}
			change(&m.Profile)
			if m.valid() {
				t.Fatal("altered manifest accepted")
			}
		})
	}
}

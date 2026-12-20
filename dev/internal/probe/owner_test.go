//go:build smoke

package probe_test

import (
	"cmp"
	"slices"
	"strings"
)

func (r target) valid() bool {
	if r.Postgres != (r.Role != "") || r.Jobs && !r.Postgres {
		return false
	}
	if r.Kind == "worker" && r.Mode == "durable" {
		return r.Postgres && r.Role == "worker" && len(r.Peers) == 0
	}
	if r.JetStream || r.Once || r.Postgres && r.Role != "app" {
		return false
	}
	switch r.Kind {
	case "worker":
		return r.Mode == "ticker" && !r.Postgres && len(r.Peers) == 0
	case "api", "rpc":
		return r.Mode == ""
	}
	return false
}

func ownerCommands(plan []target, selected target) []target {
	if !selected.Postgres {
		return []target{selected}
	}
	owner, _, _ := strings.Cut(selected.ID, "/")
	var commands []target
	for _, row := range plan {
		if row.Postgres && strings.HasPrefix(row.ID, owner+"/") {
			commands = append(commands, row)
		}
	}
	slices.SortFunc(commands, func(a, b target) int {
		return cmp.Or(cmp.Compare(a.Role, b.Role), cmp.Compare(a.ID, b.ID))
	})
	return commands
}

//go:build integration

package main

import (
	"fmt"
	"os"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	file, err := local.ParseConfigFlag("notes", "", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "notes failed, check local configuration, database readiness and shutdown events")
		os.Exit(1)
	}
	notes.Main(file, 1, 7, allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}

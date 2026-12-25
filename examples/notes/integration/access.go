//go:build integration

package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"example.com/backend/examples/notes/internal/notes"
)

func main() {
	flags := flag.NewFlagSet("notes", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "notes failed, check local configuration, database readiness and shutdown events")
		os.Exit(1)
	}
	notes.Main(*file, 1, 7, allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}

//go:build integration

package main

import (
	"flag"
	"os"

	"example.com/backend/examples/notes/internal/notes"
)

func main() {
	file := flag.String("f", "", "service configuration")
	flag.Parse()
	notes.Main(*file, 1, 7, allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}

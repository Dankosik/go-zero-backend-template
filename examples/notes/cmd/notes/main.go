package main

import (
	"flag"

	"example.com/backend/examples/notes/internal/notes"
)

func main() {
	file := flag.String("f", "etc/notes.yaml", "service configuration")
	space := flag.Int64("space", 0, "local space ID")
	actor := flag.Int64("actor", 0, "local editor ID")
	flag.Parse()
	notes.Main(*file, *space, *actor, func() bool { return *space > 0 && *actor > 0 })
}

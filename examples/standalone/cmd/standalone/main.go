package main

import (
	"example.com/backend/examples/standalone/internal/handler"
	"example.com/backend/internal/platform/httpapi"
)

func main() {
	httpapi.Main("standalone", "examples/standalone/etc/standalone.yaml", handler.Mount)
}

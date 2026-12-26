package main

import (
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.Main(app.Options(), mailapi.Mount())
}

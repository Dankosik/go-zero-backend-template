//go:build smoke

package smoke_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/probe"
)

func TestSmoke(t *testing.T) {
	const path = "/v1/double"
	probe.HTTP(t, []probe.Post{
		{Path: path, Body: `{"value":5}`, Status: 200, Want: `{"result":10}`},
		{Path: path, Body: `{"value":0}`, Status: 200, Want: `{"result":0}`},
		{Path: path, Body: `{"value":-7}`, Status: 200, Want: `{"result":-14}`},
		{Path: path, Body: `{"value":2,"value":3}`, Status: 400, Want: "invalid_request"},
		{Path: path, Body: `{"value":2,"extra":"` + probe.Marker + `"}`, Status: 400, Want: "invalid_request"},
		{Path: path, Body: `{"value":2}` + strings.Repeat(" ", 4096), Status: 413, Want: "too_large"},
		{Path: path, Body: `{"value":2}`, Media: "text/plain", Status: 415, Want: "unsupported_media_type"},
	}, nil)
}

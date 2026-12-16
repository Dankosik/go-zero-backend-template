//go:build smoke

package smoke_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/probe"
)

func TestSmoke(t *testing.T) {
	probe.HTTP(t, "/v1/double", []probe.Post{
		{Body: `{"value":5}`, Status: 200, Want: `{"result":10}`},
		{Body: `{"value":0}`, Status: 200, Want: `{"result":0}`},
		{Body: `{"value":-7}`, Status: 200, Want: `{"result":-14}`},
		{Body: `{"value":2,"value":3}`, Status: 400, Want: "invalid_request"},
		{Body: `{"value":2,"extra":"` + probe.Marker + `"}`, Status: 400, Want: "invalid_request"},
		{Body: `{"value":2}` + strings.Repeat(" ", 4096), Status: 413, Want: "too_large"},
		{Body: `{"value":2}`, Media: "text/plain", Status: 415, Want: "unsupported_media_type"},
	}, nil, nil)
}

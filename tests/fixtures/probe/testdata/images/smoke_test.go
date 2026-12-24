package smoke_test

import (
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/probe"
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

func TestQuotes(t *testing.T) {
	const path = "/v1/quotes"
	const remote = `{"source":"remote","tier":"priority","amount_cents":12345}`
	probe.HTTP(t, []probe.Post{
		{Path: path, Body: remote, Status: 200, Want: `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`},
		{Path: path, Body: `{"source":"remote","tier":"unknown","amount_cents":12345}`, Status: 400, Want: "invalid_request"},
	}, map[string]probe.Dependency{
		"rates": {
			Ready: 503,
			Outage: []probe.Post{
				{Path: path, Body: remote, Status: 503, Want: "unavailable"},
				{Path: path, Body: `{"source":"local","tier":"free","amount_cents":12345}`, Status: 200, Want: `{"source":"local","tier":"free","amount_cents":12345,"rate_bps":0,"fee_cents":0}`},
			},
		},
	})
}

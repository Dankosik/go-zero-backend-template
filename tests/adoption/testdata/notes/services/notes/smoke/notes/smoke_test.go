//go:build smoke

package smoke_test

import (
	"testing"

	"example.com/backend/internal/probe"
)

func TestSmoke(t *testing.T) {
	probe.HTTP(t, "/v1/notes/get", []probe.Post{
		{Body: `{"id":1}`, Status: 403, Want: "forbidden"},
	}, nil, nil)
}

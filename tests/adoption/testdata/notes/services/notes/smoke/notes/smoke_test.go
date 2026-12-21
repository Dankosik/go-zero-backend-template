//go:build smoke

package smoke_test

import (
	"testing"

	"example.com/backend/internal/probe"
)

func TestSmoke(t *testing.T) {
	probe.HTTP(t, []probe.Post{
		{Path: "/v1/notes/get", Body: `{"id":1}`, Status: 403, Want: "forbidden"},
	}, nil)
}

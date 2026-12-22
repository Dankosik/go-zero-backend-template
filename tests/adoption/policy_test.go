//go:build integration

package adoption_test

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/probe"
)

func TestPolicy(t *testing.T) {
	t.Parallel()
	t.Run("unavailable", func(t *testing.T) {
		t.Parallel()
		cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=readonly", "-count=1", "-tags=integration", "-run", "^TestData$", ".")
		cmd.Env = append(cmd.Environ(), "DOCKER_CONFIG="+t.TempDir(), "DOCKER_CONTEXT=missing-data-test-context")
		out, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("--- FAIL: TestData")) || !bytes.Contains(out, []byte("docker context:")) {
			t.Fatal("missing Docker must block the data suite")
		}
	})
	t.Run("marker", func(t *testing.T) {
		t.Parallel()
		l := newLab(t)
		id := l.start(t, "65532:65532", "printf", nil, pgImage, "%s", probe.Marker)
		status, output, err := waitOutput(t.Context(), id)
		if err == nil || !strings.Contains(err.Error(), "sensitive marker") || status != "" || len(output) != 0 ||
			strings.Contains(err.Error(), probe.Marker) {
			t.Fatal("sensitive process output escaped the probe")
		}
	})
}

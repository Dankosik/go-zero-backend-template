package probe_test

import (
	"strings"
	"sync"
	"testing"

	"example.com/backend/tests/fixtures/probe"
)

func TestSyncBufferConcurrentWriteAndString(t *testing.T) {
	t.Parallel()
	var buf probe.SyncBuffer
	if got := buf.String(); got != "" {
		t.Fatalf("empty String() = %q, want empty", got)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				n, err := buf.Write([]byte("line\n"))
				if err != nil || n != len("line\n") {
					t.Errorf("write = (%d, %v), want (%d, nil)", n, err, len("line\n"))
				}
				_ = buf.String()
			}
		})
	}
	wg.Wait()

	want := strings.Repeat("line\n", 8*50)
	if got := buf.String(); got != want {
		t.Fatalf("String() len=%d, want %d", len(got), len(want))
	}
}

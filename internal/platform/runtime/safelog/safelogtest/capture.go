package safelogtest

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/runtime/safelog"
)

type Buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *Buffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *Buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *Buffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func Capture(t testing.TB) *Buffer {
	t.Helper()
	buf := &Buffer{}
	t.Cleanup(safelog.InstallWriter(buf))
	return buf
}

func CaptureRaw(t testing.TB) *Buffer {
	t.Helper()
	buf := &Buffer{}
	prev := logx.Reset()
	logx.SetWriter(logx.NewWriter(buf))
	t.Cleanup(func() { logx.SetWriter(prev) })
	return buf
}

func Discard(t testing.TB) {
	t.Helper()
	t.Cleanup(safelog.InstallWriter(io.Discard))
}

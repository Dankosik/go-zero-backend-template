package correlation

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/trace"
)

const redactedValue = "[redacted]"

var sensitiveByLastByte = func() [256][]string {
	var tokens [256][]string
	for _, token := range []string{
		"authorization", "cookie", "token", "secret", "password", "passwd",
		"apikey", "privatekey", "session", "csrf", "signature",
	} {
		last := token[len(token)-1]
		tokens[last] = append(tokens[last], token)
	}
	return tokens
}()

type handlerOp struct {
	group string
	attrs []slog.Attr
}

type contextHandler struct {
	base slog.Handler
	fast slog.Handler
	ops  []handlerOp
}

func NewHandler(w io.Writer) slog.Handler {
	if w == nil {
		w = io.Discard
	}
	base := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       slog.LevelInfo,
		ReplaceAttr: redactAttr,
	})
	return &contextHandler{base: base, fast: base}
}

func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(NewHandler(w))
}

func (h *contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.fast.Enabled(ctx, level)
}

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	extra := appendContextAttrs(ctx, make([]slog.Attr, 0, 3))
	if len(extra) == 0 {
		return h.fast.Handle(ctx, r)
	}
	if len(h.ops) == 0 {
		cloned := r.Clone()
		cloned.AddAttrs(extra...)
		return h.base.Handle(ctx, cloned)
	}
	target := h.base.WithAttrs(slices.Clone(extra))
	for _, op := range h.ops {
		if op.group != "" {
			target = target.WithGroup(op.group)
		} else {
			target = target.WithAttrs(op.attrs)
		}
	}
	return target.Handle(ctx, r)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	if len(h.ops) == 0 {
		next := h.base.WithAttrs(attrs)
		return &contextHandler{base: next, fast: next}
	}
	ops := append(slices.Clip(h.ops), handlerOp{attrs: slices.Clone(attrs)})
	return &contextHandler{
		base: h.base,
		fast: h.fast.WithAttrs(attrs),
		ops:  ops,
	}
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	ops := append(slices.Clip(h.ops), handlerOp{group: name})
	return &contextHandler{
		base: h.base,
		fast: h.fast.WithGroup(name),
		ops:  ops,
	}
}

func appendContextAttrs(ctx context.Context, attrs []slog.Attr) []slog.Attr {
	if ctx == nil {
		return attrs
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		attrs = append(attrs,
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	if ref := OperationRef(ctx); ref != "" {
		attrs = append(attrs, slog.String("op_ref", ref))
	}
	return attrs
}

func redactAttr(groups []string, a slog.Attr) slog.Attr {
	if isSensitiveKey(a.Key) || slices.ContainsFunc(groups, isSensitiveKey) {
		return slog.String(a.Key, redactedValue)
	}
	return a
}

func isSensitiveKey(key string) bool {
	normalized := make([]byte, 0, len(key))
	for i := range len(key) {
		c := key[i]
		if c == '-' || c == '_' || c == '.' {
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		normalized = append(normalized, c)
		for _, token := range sensitiveByLastByte[c] {
			if bytes.HasSuffix(normalized, []byte(token)) {
				return true
			}
		}
	}
	return false
}

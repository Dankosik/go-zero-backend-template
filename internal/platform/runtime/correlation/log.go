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
	beforeGroup slog.Handler
	grouped     slog.Handler
	groupOps    []handlerOp
}

func NewHandler(w io.Writer) slog.Handler {
	if w == nil {
		w = io.Discard
	}
	beforeGroup := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       slog.LevelInfo,
		ReplaceAttr: redactAttr,
	})
	return &contextHandler{beforeGroup: beforeGroup, grouped: beforeGroup}
}

func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(NewHandler(w))
}

func (h *contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.grouped.Enabled(ctx, level)
}

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	extra := appendContextAttrs(ctx, make([]slog.Attr, 0, 3))
	if len(extra) == 0 {
		return h.grouped.Handle(ctx, r)
	}
	if len(h.groupOps) == 0 {
		cloned := r.Clone()
		cloned.AddAttrs(extra...)
		return h.beforeGroup.Handle(ctx, cloned)
	}
	target := h.beforeGroup.WithAttrs(extra)
	for _, op := range h.groupOps {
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
	if len(h.groupOps) == 0 {
		next := h.beforeGroup.WithAttrs(attrs)
		return &contextHandler{beforeGroup: next, grouped: next}
	}
	groupOps := append(slices.Clip(h.groupOps), handlerOp{attrs: slices.Clone(attrs)})
	return &contextHandler{
		beforeGroup: h.beforeGroup,
		grouped:     h.grouped.WithAttrs(attrs),
		groupOps:    groupOps,
	}
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groupOps := append(slices.Clip(h.groupOps), handlerOp{group: name})
	return &contextHandler{
		beforeGroup: h.beforeGroup,
		grouped:     h.grouped.WithGroup(name),
		groupOps:    groupOps,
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

package logic_test

import (
	"context"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"example.com/backend/examples/rpc/calculations/internal/logic"
)

func TestDirectCalculation(t *testing.T) {
	list := exec.CommandContext(t.Context(), "go", "list", "-deps", ".")
	out, err := list.Output()
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(strings.Fields(string(out)), "net") {
		t.Fatal("direct calculation imports the network stack")
	}
	c := logic.Calculator{
		Rate: func(_ context.Context, tier string) (int64, error) {
			if tier == "standard" {
				return 100, nil
			}
			return 250, nil
		},
		Amount: func(context.Context, string) (int64, error) { return 12345, nil },
	}
	result, err := c.Final(t.Context(), "priority", "book")
	if err != nil || result.RateBPS != 250 || result.AmountMinor == nil || *result.AmountMinor != 12345 ||
		result.FeeMinor == nil || *result.FeeMinor != 308 || result.Missing != "" {
		t.Fatalf("direct result: %+v, %v", result, err)
	}
	result, err = c.Final(t.Context(), "standard", "book")
	if err != nil || result.RateBPS != 100 || result.AmountMinor == nil || *result.AmountMinor != 12345 ||
		result.FeeMinor == nil || *result.FeeMinor != 123 || result.Missing != "" {
		t.Fatalf("standard result: %+v, %v", result, err)
	}
	for _, bad := range []struct{ tier, product string }{
		{"priority", ""},
		{"standard", ""},
		{"unknown", "book"},
	} {
		if _, err := c.Final(t.Context(), bad.tier, bad.product); !errors.Is(err, logic.ErrInvalidRequest) {
			t.Fatalf("invalid input (%q, %q) got %v, want ErrInvalidRequest", bad.tier, bad.product, err)
		}
	}
	c.Amount = func(context.Context, string) (int64, error) { return 0, logic.ErrUnavailable }
	if _, err := c.Final(t.Context(), "priority", "book"); !errors.Is(err, logic.ErrUnavailable) {
		t.Fatalf("missing amount accepted for final calculation: %v", err)
	}
	result, err = c.Preview(t.Context(), "priority", "book")
	if err != nil || result.RateBPS != 250 || result.AmountMinor != nil || result.FeeMinor != nil || result.Missing != "catalog" {
		t.Fatalf("partial preview: %+v, %v", result, err)
	}
}

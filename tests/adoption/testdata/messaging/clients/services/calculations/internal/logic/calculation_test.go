//go:build foundation

package logic_test

import (
	"context"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/adoption/testdata/messaging/clients/services/calculations/internal/logic"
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
		Rate:   func(context.Context, string) (int64, error) { return 250, nil },
		Amount: func(context.Context, string) (int64, error) { return 12345, nil },
	}
	result, err := c.Final(t.Context(), "priority", "book")
	if err != nil || result.RateBPS != 250 || result.AmountMinor == nil || *result.AmountMinor != 12345 ||
		result.FeeMinor == nil || *result.FeeMinor != 308 || result.Missing != "" {
		t.Fatalf("direct result: %+v, %v", result, err)
	}
	c.Amount = func(context.Context, string) (int64, error) { return 0, logic.ErrUnavailable }
	if _, err := c.Final(t.Context(), "priority", "book"); err != logic.ErrUnavailable {
		t.Fatalf("missing amount accepted for final calculation: %v", err)
	}
	result, err = c.Preview(t.Context(), "priority", "book")
	if err != nil || result.RateBPS != 250 || result.AmountMinor != nil || result.FeeMinor != nil || result.Missing != "catalog" {
		t.Fatalf("partial preview: %+v, %v", result, err)
	}
}

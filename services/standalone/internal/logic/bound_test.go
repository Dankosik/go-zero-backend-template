package logic

import (
	"testing"

	"example.com/backend/services/standalone/internal/types"
)

func TestDoubleWidensBeforeMultiplication(t *testing.T) {
	n := int32(-2147483648)
	result, err := (&DoubleLogic{}).Double(&types.DoubleRequest{Value: &n})
	if err != nil || result.Result != -4294967296 {
		t.Fatalf("double = %+v, %v", result, err)
	}
}

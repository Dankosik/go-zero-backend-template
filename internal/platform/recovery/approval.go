package recovery

import (
	"encoding/json/v2"
	"errors"
	"os"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var ErrApproval = errors.New("recovery_approval_invalid")

type Config struct {
	Postgres     postgres.Config
	Operator     string
	ApprovalFile string
}

func LoadApproval[A any](
	path, operator string,
	actor func(A) string,
	validate func(A) error,
) (A, error) {
	var zero A
	if strings.TrimSpace(path) == "" || strings.TrimSpace(operator) == "" || actor == nil || validate == nil {
		return zero, ErrApproval
	}
	stat, err := os.Stat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0o077 != 0 {
		return zero, ErrApproval
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied approval file path
	if err != nil {
		return zero, ErrApproval
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		_ = f.Close()
		return zero, ErrApproval
	}
	var a A
	err = json.UnmarshalRead(f, &a, json.RejectUnknownMembers(true))
	if err := errors.Join(err, f.Close()); err != nil {
		return zero, ErrApproval
	}
	if actor(a) != operator {
		return zero, ErrApproval
	}
	if err := validate(a); err != nil {
		return zero, err
	}
	return a, nil
}

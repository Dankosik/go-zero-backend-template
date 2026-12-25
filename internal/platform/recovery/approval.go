package recovery

import (
	"encoding/json/v2"
	"errors"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var ErrApproval = errors.New("recovery_approval_invalid")

type Config struct {
	Postgres     postgres.Config `yaml:"Postgres"`
	Operator     string          `yaml:"Operator"`
	ApprovalFile string          `yaml:"ApprovalFile"`
}

func LoadApproval[A any](
	path, operator string,
	actor func(A) string,
	validate func(A) error,
) (A, error) {
	var zero A
	if strings.TrimSpace(operator) == "" || actor == nil || validate == nil {
		return zero, ErrApproval
	}
	f, err := openRegularFile(path, true, ErrApproval)
	if err != nil {
		return zero, err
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

package repair

import (
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river/rivertype"
)

func TestVerifyPostconditions(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	target := Target{ID: 42, Kind: "mail_send_v1", Queue: "mail", Attempt: 2}
	valid := func() *rivertype.JobRow {
		return &rivertype.JobRow{
			ID:          42,
			Kind:        "mail_send_v1",
			Queue:       "mail",
			State:       rivertype.JobStateAvailable,
			Attempt:     2,
			MaxAttempts: 3,
		}
	}

	if err := verify(valid(), target); err != nil {
		t.Fatalf("valid job rejected: %v", err)
	}

	cases := []struct {
		name string
		job  func() *rivertype.JobRow
		want error
	}{
		{
			name: "nil_job",
			job:  func() *rivertype.JobRow { return nil },
			want: ErrMismatch,
		},
		{
			name: "wrong_id",
			job: func() *rivertype.JobRow {
				j := valid()
				j.ID = 43
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "wrong_kind",
			job: func() *rivertype.JobRow {
				j := valid()
				j.Kind = "other_v1"
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "wrong_queue",
			job: func() *rivertype.JobRow {
				j := valid()
				j.Queue = "other"
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "running_same_attempt",
			job: func() *rivertype.JobRow {
				j := valid()
				j.State = rivertype.JobStateRunning
				return j
			},
			want: ErrRunning,
		},
		{
			name: "running_advanced_attempt",
			job: func() *rivertype.JobRow {
				j := valid()
				j.State = rivertype.JobStateRunning
				j.Attempt = 3
				return j
			},
			want: ErrRunning,
		},
		{
			name: "running_wrong_kind_is_mismatch",
			job: func() *rivertype.JobRow {
				j := valid()
				j.State = rivertype.JobStateRunning
				j.Kind = "other_v1"
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "running_wrong_queue_is_mismatch",
			job: func() *rivertype.JobRow {
				j := valid()
				j.State = rivertype.JobStateRunning
				j.Queue = "other"
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "non_available_state",
			job: func() *rivertype.JobRow {
				j := valid()
				j.State = rivertype.JobStateCompleted
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "stale_attempt",
			job: func() *rivertype.JobRow {
				j := valid()
				j.Attempt = 3
				j.MaxAttempts = 4
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "finalized_at_non_nil",
			job: func() *rivertype.JobRow {
				j := valid()
				j.FinalizedAt = &now
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "max_attempts_equal_attempt",
			job: func() *rivertype.JobRow {
				j := valid()
				j.MaxAttempts = 2
				return j
			},
			want: ErrMismatch,
		},
		{
			name: "max_attempts_below_attempt",
			job: func() *rivertype.JobRow {
				j := valid()
				j.MaxAttempts = 1
				return j
			},
			want: ErrMismatch,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := verify(tc.job(), target); !errors.Is(err, tc.want) {
				t.Fatalf("verify(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

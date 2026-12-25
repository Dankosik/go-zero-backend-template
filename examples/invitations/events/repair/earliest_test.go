package repair

import (
	"testing"
	"time"

	"github.com/riverqueue/river/rivertype"
)

func TestEarliestJobTime(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)

	for _, tc := range []struct {
		name string
		job  *rivertype.JobRow
		want *time.Time
	}{
		{
			name: "zero_fields",
			job:  &rivertype.JobRow{},
			want: nil,
		},
		{
			name: "created_only",
			job:  &rivertype.JobRow{CreatedAt: t1},
			want: &t1,
		},
		{
			name: "attempted_earlier_than_created",
			job:  &rivertype.JobRow{CreatedAt: t2, AttemptedAt: &t1},
			want: &t1,
		},
		{
			name: "error_at_earliest_ignoring_zero_error_time",
			job: &rivertype.JobRow{
				CreatedAt:   t2,
				AttemptedAt: &t1,
				Errors: []rivertype.AttemptError{
					{},
					{At: t0},
					{At: t2},
				},
			},
			want: &t0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := earliestJobTime(tc.job)
			if tc.want == nil {
				if got != nil {
					t.Fatalf("earliestJobTime() = %v, want nil", *got)
				}
				return
			}
			if got == nil || !got.Equal(*tc.want) {
				t.Fatalf("earliestJobTime() = %v, want %v", got, *tc.want)
			}
		})
	}
}

package jobs

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river/rivertype"
)

func TestLateAdmissionWaitsForRiverStopWithinDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, stop := context.WithCancel(t.Context())
		stop()
		a := admission{parent: parent}
		next := func(context.Context) error {
			t.Fatal("late claim entered the worker")
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(config().SoftStopTimeout, cancel)
		if err := a.Work(ctx, nil, next); err != context.Canceled || ctx.Err() == nil {
			t.Errorf("returned %v before River cancelled the attempt", err)
		}
		start := time.Now()
		if err := a.Work(t.Context(), nil, next); err == nil || time.Since(start) >= 3*time.Second {
			t.Errorf("late admission without River cancellation returned %v after %v", err, time.Since(start))
		}
	})
}

func TestAdmissionDistinguishesInterruptionFromWorkerFailure(t *testing.T) {
	cause := errors.New("stop")
	private := errors.New("private")
	for _, tc := range []struct{ returned, want error }{
		{fmt.Errorf("private: %w", context.Canceled), context.Canceled},
		{fmt.Errorf("private: %w", cause), context.Canceled},
		{errors.Join(context.Canceled, private), errFailed},
		{private, errFailed},
	} {
		parent, stop := context.WithCancel(t.Context())
		ctx, cancel := context.WithCancelCause(t.Context())
		a := admission{parent: parent}
		err := a.Work(ctx, &rivertype.JobRow{}, func(context.Context) error {
			stop()
			cancel(cause)
			return tc.returned
		})
		if err != tc.want {
			t.Errorf("worker returned %v, got %v, want %v", tc.returned, err, tc.want)
		}
	}
}

package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx/logtest"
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
		mailSoftStop, mailDrain := 6*time.Second, 8*time.Second
		mailAdmission := admission{parent: parent, stopWait: mailSoftStop + (mailDrain-mailSoftStop)/2}
		mailCtx, mailCancel := context.WithCancel(t.Context())
		time.AfterFunc(mailSoftStop, mailCancel)
		if err := mailAdmission.Work(mailCtx, nil, next); err != context.Canceled || mailCtx.Err() == nil {
			t.Errorf("mail late admission returned %v before 6s SoftStopTimeout", err)
		}
		mailStart := time.Now()
		if err := mailAdmission.Work(t.Context(), nil, next); err == nil || time.Since(mailStart) <= mailSoftStop || time.Since(mailStart) >= mailDrain {
			t.Errorf("mail late admission without cancel returned %v after %v", err, time.Since(mailStart))
		}
	})
}

func TestAdmissionDistinguishesInterruptionFromWorkerFailure(t *testing.T) {
	log := logtest.NewCollector(t)
	cause := errors.New("stop")
	private := errors.New("private")
	for _, tc := range []struct {
		returned, want error
		outcome        string
	}{
		{fmt.Errorf("private: %w", context.Canceled), context.Canceled, "interrupted"},
		{fmt.Errorf("private: %w", cause), context.Canceled, "interrupted"},
		{errors.Join(context.Canceled, private), errFailed, "failed"},
		{private, errFailed, "failed"},
		{river.JobCancel(private), river.JobCancel(errFailed), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(private)), river.JobCancel(errFailed), "cancelled"},
		{errors.Join(river.JobCancel(private), private), errFailed, "failed"},
		{fmt.Errorf("private: %w", ErrRejected), ErrRejected, "failed"},
		{ErrNotAuthorized, ErrNotAuthorized, "failed"},
		{ErrBrokerUnavailable, ErrBrokerUnavailable, "failed"},
		{ErrUnconfirmed, ErrUnconfirmed, "failed"},
		{fmt.Errorf("private: %w", ErrMailUnconfirmed), ErrMailUnconfirmed, "failed"},
		{ErrMailRateLimited, ErrMailRateLimited, "failed"},
		{ErrMailAuthOrDomain, ErrMailAuthOrDomain, "failed"},
		{river.JobCancel(ErrMailRejected), river.JobCancel(ErrMailRejected), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(ErrMailConflict)), river.JobCancel(ErrMailConflict), "cancelled"},
		{river.JobCancel(fmt.Errorf("private: %w", ErrMailReconciliationRequired)), river.JobCancel(ErrMailReconciliationRequired), "cancelled"},
		{river.JobCancel(errors.Join(ErrMailRejected, private)), river.JobCancel(errFailed), "cancelled"},
		{errors.Join(river.JobCancel(ErrMailRejected), private), errFailed, "failed"},
		{errors.Join(ErrNotAuthorized, private), errFailed, "failed"},
		{nil, errPanic, "panic"},
	} {
		log.Reset()
		parent, stop := context.WithCancel(t.Context())
		ctx, cancel := context.WithCancelCause(t.Context())
		a := admission{parent: parent}
		err := a.Work(ctx, &rivertype.JobRow{}, func(context.Context) error {
			stop()
			cancel(cause)
			if tc.returned == nil {
				panic(private)
			}
			return tc.returned
		})
		if !errors.Is(err, tc.want) || err.Error() != tc.want.Error() {
			t.Errorf("worker returned %v, got %v, want %v", tc.returned, err, tc.want)
		}
		var entry struct{ Outcome, Reason string }
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != tc.outcome || entry.Reason != tc.want.Error() || strings.Contains(log.String(), "private") {
			t.Errorf("worker returned %v, unexpected attempt log %s", tc.returned, log.String())
		}
	}
}

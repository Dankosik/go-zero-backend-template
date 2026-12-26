//go:build integration

package probe_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestOffline(t *testing.T) {
	ctx := t.Context()
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	var warmWG sync.WaitGroup
	warm := make(chan reply, 8)
	for range 4 {
		for _, endpoint := range []string{api, replica} {
			warmWG.Go(func() { warm <- request(ctx, endpoint, "/v1/notes/get", item(5)) })
		}
	}
	warmWG.Wait()
	close(warm)
	for r := range warm {
		r.expect(t, 200, representation(5))
	}
	before := reads(t, observer)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	var heldWG sync.WaitGroup
	heldCtx, stopHeld := context.WithCancel(ctx)
	defer func() {
		stopHeld()
		execCleanupSQL(t, blocker, "ROLLBACK")
		heldWG.Wait()
	}()
	done := make(chan reply, 4)
	for _, endpoint := range []string{api, replica, api, replica} {
		heldWG.Go(func() { done <- request(heldCtx, endpoint, display, item(5)) })
	}
	held(t, observer, "notes_app", 2)
	for _, endpoint := range []string{api, replica} {
		get(ctx, endpoint, "/livez").expect(t, 200, "")
	}
	assertSQL(t, observer, `SELECT count(*)=2 FROM pg_stat_activity WHERE usename='notes_app' AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`)
	execSQL(t, blocker, "ROLLBACK")
	heldWG.Wait()
	close(done)
	for r := range done {
		r.expect(t, 200, representation(5))
	}
	if reads(t, observer) != before+2 {
		t.Fatalf("expected two coalesced reads across replicas, got %d", reads(t, observer)-before)
	}
	for _, endpoint := range []string{api, replica} {
		get(ctx, endpoint, "/readyz").expect(t, 200, "")
		request(ctx, endpoint, "/v1/notes/get", item(5)).expect(t, 200, representation(5))
	}
	for step, many := range []bool{false, true} {
		func() {
			time.Sleep(150 * time.Millisecond)
			note := 90 + step
			type sample struct {
				r   reply
				id  int
				lag time.Duration
			}
			const total = 120
			results := make(chan sample, total+2)
			var loadWG sync.WaitGroup
			loadCtx, stopLoad := context.WithCancel(ctx)
			defer func() {
				stopLoad()
				loadWG.Wait()
			}()
			before = reads(t, observer)
			var times []time.Duration
			start := time.Now()
			for i := range total {
				interval := 10 * time.Millisecond / time.Duration(step+1)
				scheduled := start.Add(time.Duration(i/4) * interval)
				time.Sleep(time.Until(scheduled))
				loadWG.Go(func() {
					address := []string{api, replica}[i%2]
					id := 5
					if many {
						id = 5 + i%60
					}
					r := request(loadCtx, address, display, item(id))
					results <- sample{r, id, time.Since(scheduled)}
				})
				if i == 48 {
					loadWG.Go(func() {
						results <- sample{r: request(loadCtx, api, rename, change(note, 1, note, "committed")), id: -1}
					})
					loadWG.Go(func() { results <- sample{r: get(loadCtx, replica, "/readyz"), id: -2} })
				}
			}
			ok, rejected := 0, 0
			for range total + 2 {
				got := <-results
				switch got.id {
				case -1:
					if got.r.status != 200 {
						var problem struct {
							Code string `json:"code"`
						}
						code := "other"
						if json.Unmarshal([]byte(got.r.body), &problem) == nil && slices.Contains([]string{"internal", "unavailable", "version_conflict", "idempotency_payload_mismatch", "outcome_unknown", "timeout"}, problem.Code) {
							code = problem.Code
						}
						var persisted bool
						if err := observer.QueryRow(ctx, "SELECT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND note_id=$1)", note).Scan(&persisted); err != nil {
							t.Fatal("cannot reconcile failed write during cache outage")
						}
						t.Fatalf("write during outage returned HTTP %d (%s), receipt present=%t", got.r.status, code, persisted)
					}
					got.r.expect(t, 200, `{"revision":2}`)
					continue
				case -2:
					got.r.expect(t, 200, "")
					continue
				}
				times = append(times, got.lag)
				switch got.r.status {
				case 200:
					got.r.expect(t, 200, representation(got.id))
					ok++
				case 503:
					got.r.expect(t, 503, "unavailable")
					rejected++
				default:
					t.Fatalf("offline response %d", got.r.status)
				}
			}
			elapsed := time.Since(start)
			calls := reads(t, observer) - before
			slices.Sort(times)
			summary := fmt.Sprintf("many=%t sent=%d ok=%d shed=%d sql=%d elapsed_ms=%d p95_ms=%d p99_ms=%d", many, total, ok, rejected, calls, elapsed.Milliseconds(), times[(total*95-1)/100].Milliseconds(), times[(total*99-1)/100].Milliseconds())
			t.Log("display load", summary)
			if ok == 0 || calls == 0 || calls > ok || times[len(times)-1] >= time.Second {
				t.Fatal("unbounded, slow or unavailable fallback", summary)
			}
			request(ctx, api, "/v1/notes/get", item(note)).expect(t, 200, `{"title":"committed","revision":2}`)
			assertSQL(t, observer, "SELECT count(*)=1 AND bool_and(expected=1 AND title='committed') FROM app.edit WHERE space_id=1 AND note_id=$1 AND actor=7", note)
		}()
	}
}

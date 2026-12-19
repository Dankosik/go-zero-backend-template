//go:build data

package probe_test

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestOffline(t *testing.T) {
	ctx := t.Context()
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	warm := make(chan reply, 8)
	for range 4 {
		for _, endpoint := range []string{api, replica} {
			go func() { warm <- request(ctx, endpoint, "/v1/notes/get", item(5)) }()
		}
	}
	for range 8 {
		(<-warm).expect(t, 200, representation(5))
	}
	before := reads(t, observer)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	done := make(chan reply, 4)
	for _, endpoint := range []string{api, replica, api, replica} {
		go func() { done <- request(ctx, endpoint, display, item(5)) }()
	}
	held(t, observer, "notes_app", 4)
	for _, endpoint := range []string{api, replica} {
		request(ctx, endpoint, display, item(5)).expect(t, 503, "unavailable")
	}
	execSQL(t, blocker, "ROLLBACK")
	for range 4 {
		(<-done).expect(t, 200, representation(5))
	}
	if reads(t, observer) != before+4 {
		t.Fatal("expected exactly four concurrent reads")
	}
	for _, endpoint := range []string{api, replica} {
		request(ctx, endpoint, "/readyz", "").expect(t, 200, "")
		request(ctx, endpoint, "/v1/notes/get", item(5)).expect(t, 200, representation(5))
	}
	for step, many := range []bool{false, true} {
		time.Sleep(150 * time.Millisecond)
		type sample struct {
			r   reply
			id  int
			lag time.Duration
		}
		const total = 120
		results := make(chan sample, total)
		before = reads(t, observer)
		var times []time.Duration
		start := time.Now()
		for i := range total {
			interval := 10 * time.Millisecond / time.Duration(step+1)
			scheduled := start.Add(time.Duration(i/4) * interval)
			time.Sleep(time.Until(scheduled))
			go func() {
				address := []string{api, replica}[i%2]
				id := 5
				if many {
					id = 5 + i%60
				}
				r := request(ctx, address, display, item(id))
				results <- sample{r, id, time.Since(scheduled)}
			}()
			if i == 48 {
				note := 90
				if many {
					note = 91
				}
				go func() { results <- sample{r: request(ctx, api, rename, change(note, 1, note, "committed")), id: -1} }()
				go func() { results <- sample{r: request(ctx, replica, "/readyz", ""), id: -2} }()
			}
		}
		ok, rejected := 0, 0
		for range total + 2 {
			got := <-results
			switch got.id {
			case -1:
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
		if ok == 0 || rejected == 0 || calls != ok || calls > int(40*elapsed.Seconds())+6 || times[len(times)-1] >= time.Second {
			t.Fatal("unbounded, slow or unavailable fallback", summary)
		}
		note := 90
		if many {
			note = 91
		}
		request(ctx, api, "/v1/notes/get", item(note)).expect(t, 200, `{"title":"committed","revision":2}`)
	}
}

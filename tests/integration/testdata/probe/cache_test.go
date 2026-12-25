//go:build integration

package probe_test

import (
	"bufio"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	cache "example.com/backend/internal/platform/redis"
	"example.com/backend/tests/fixtures/probe"
)

const display = "/v1/notes/display"

func key(id int) string { return fmt.Sprintf("local:notes:display:v2:1:public:ru:%d", id) }

func cacheConfig() cache.Config {
	return cache.Config{
		Address: "127.0.0.1:6380", User: "notes_display", PasswordFile: "/run/probe/notes_display", CAFile: trust, MaxConns: 2,
	}
}

func openCache(t *testing.T, cfg cache.Config) *redis.Client {
	t.Helper()
	c, err := cache.NewClient("notes", cfg)
	if err != nil {
		t.Fatal("cache configuration rejected")
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func operator(t *testing.T) *redis.Client {
	t.Helper()
	cfg := *openCache(t, cacheConfig()).Options()
	password, err := os.ReadFile("/run/probe/valkey_admin")
	if err != nil {
		t.Fatal("operator credential unavailable")
	}
	cfg.Username = "operator"
	cfg.Password = string(password)
	cfg.MaxRetries = -1
	cfg.DialTimeout = time.Second
	cfg.ReadTimeout = time.Second
	cfg.WriteTimeout = time.Second
	c := redis.NewClient(&cfg)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		return struct{}{}, c.Ping(ctx).Err()
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("Valkey not accepting authenticated TLS connections (%T)", err)
	}
	return c
}

func checkACL(t *testing.T, c *redis.Client) {
	t.Helper()
	rows, err := c.Do(t.Context(), "ACL", "LOG", 10).Slice()
	if err != nil || len(rows) != 0 {
		t.Fatal("unexpected denials for authorized traffic")
	}
}

func TestValkey(t *testing.T) {
	op := operator(t)
	ctx := t.Context()
	server, err := op.Info(ctx, "server").Result()
	if err != nil || !strings.Contains(server, "valkey_version:9.2.2") {
		t.Fatal("wrong Valkey server")
	}
	client := openCache(t, cacheConfig())
	k := key(100)
	if !errors.Is(client.Get(ctx, k).Err(), redis.Nil) {
		t.Fatal("expected a cold authenticated miss")
	}
	if client.Set(ctx, k, "", time.Second).Err() != nil {
		t.Fatal("SET denied")
	}
	if value, err := client.Get(ctx, k).Result(); err != nil || value != "" {
		t.Fatal("empty value is not a miss")
	}
	if op.PTTL(ctx, k).Val() <= 0 || client.Del(ctx, k).Val() != 1 {
		t.Fatal("expiration or deletion failed")
	}
	checkACL(t, op)
	bad := cacheConfig()
	bad.Address = "127.0.0.2:6380"
	if _, ok := errors.AsType[x509.HostnameError](openCache(t, bad).Get(ctx, k).Err()); !ok {
		t.Fatal("wrong IP was not rejected by TLS")
	}
	bad = cacheConfig()
	bad.CAFile = "/run/probe/other.crt"
	if _, ok := errors.AsType[x509.UnknownAuthorityError](openCache(t, bad).Get(ctx, k).Err()); !ok {
		t.Fatal("untrusted CA was not rejected")
	}
	for _, err := range []error{client.Get(ctx, "local:other:display:v2:1:public:ru:1").Err(), client.Do(ctx, "INCR", k).Err()} {
		if err == nil || !strings.HasPrefix(err.Error(), "NOPERM") {
			t.Fatal("expected a specific ACL denial")
		}
	}
	bad = cacheConfig()
	bad.PasswordFile = "/run/probe/valkey_admin"
	if err := openCache(t, bad).Get(ctx, k).Err(); err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatal("expected a password rejection")
	}
	if op.Do(ctx, "ACL", "LOG", "RESET").Err() != nil {
		t.Fatal("ACL log reset failed")
	}
}

func TestValkeyDNS(t *testing.T) {
	ctx := t.Context()
	op := operator(t)
	cfg := cacheConfig()
	cfg.Address = "valkey.test:6380"
	client := openCache(t, cfg)
	k := key(101)
	if !errors.Is(client.Get(ctx, k).Err(), redis.Nil) {
		t.Fatal("expected cold miss over DNS TLS")
	}
	if client.Set(ctx, k, "dns", time.Second).Err() != nil {
		t.Fatal("DNS SET failed")
	}
	if got, err := client.Get(ctx, k).Result(); err != nil || got != "dns" {
		t.Fatal("DNS GET failed")
	}
	if client.Del(ctx, k).Val() != 1 {
		t.Fatal("DNS DEL failed")
	}
	wrong := cfg
	wrong.Address = "other.test:6380"
	if hostErr, ok := errors.AsType[x509.HostnameError](openCache(t, wrong).Get(ctx, k).Err()); !ok || hostErr.Host != "other.test" {
		t.Fatal("expected DNS SAN mismatch at same IP")
	}
	checkACL(t, op)
}

func TestNoCache(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	observer := session(t, "postgres")
	execSQL(t, observer, "SELECT public.pg_stat_statements_reset()")
	first := request(ctx, api, display, item(110))
	first.expect(t, 200, representation(110))
	if first.header.Get("Cache-Control") != "no-store" {
		t.Fatal("missing Cache-Control no-store on cache-less display")
	}
	if reads(t, observer) != 1 {
		t.Fatal("expected one source read on cache-less display")
	}
	request(ctx, api, display, item(110)).expect(t, 200, representation(110))
	if reads(t, observer) != 2 {
		t.Fatal("expected direct primary read without cache")
	}
	request(ctx, api, rename, change(110, 1, 110, "nocache")).expect(t, 200, `{"revision":2}`)
	time.Sleep(55 * time.Millisecond)
	request(ctx, api, display, item(110)).expect(t, 200, `{"title":"nocache","revision":2}`)
	get(ctx, api, "/readyz").expect(t, 200, "")
}

func reads(t *testing.T, c *pgx.Conn) int {
	t.Helper()
	var n int
	if err := c.QueryRow(t.Context(), `SELECT coalesce(sum(calls),0)::bigint FROM public.pg_stat_statements
 WHERE userid='notes_app'::regrole AND query ILIKE 'SELECT title, revision%FROM app.note%'`).Scan(&n); err != nil {
		t.Fatal("read accounting unavailable")
	}
	return n
}

func item(id int) string           { return fmt.Sprintf(`{"id":%d}`, id) }
func representation(id int) string { return fmt.Sprintf(`{"title":"item-%d","revision":1}`, id) }
func TestDisplay(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	awaitReady(t, replica)
	op := operator(t)
	observer := session(t, "postgres")
	execSQL(t, observer, "SELECT public.pg_stat_statements_reset()")
	first := request(ctx, api, display, item(1))
	first.expect(t, 200, representation(1))
	if first.header.Get("Cache-Control") != "no-store" {
		t.Fatal("missing Cache-Control no-store on cold display")
	}
	if reads(t, observer) != 1 {
		t.Fatal("cold miss did not cause exactly one source read")
	}
	raw, err := op.Get(ctx, key(1)).Bytes()
	if err != nil {
		t.Fatal("missing cached display")
	}
	ttl, err := op.PTTL(ctx, key(1)).Result()
	if err != nil || ttl <= 0 || ttl > 1949*time.Millisecond {
		t.Fatal("missing bounded fill")
	}
	execSQL(t, observer, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	warm := request(ctx, replica, display, item(1))
	warm.expect(t, 200, representation(1))
	if warm.header.Get("Cache-Control") != "no-store" {
		t.Fatal("missing Cache-Control no-store on warm display")
	}
	execSQL(t, observer, "ROLLBACK")
	if reads(t, observer) != 1 {
		t.Fatal("cache hit entered SQL")
	}
	for _, invalid := range []string{"", "{}", probe.Marker, "oversized", "format", "key", "space_id", "visibility", "locale", "id", "title", "revision", "unknown_envelope", "unknown_value", "future", "old"} {
		value := invalid
		var env map[string]any
		if json.Unmarshal(raw, &env) != nil {
			t.Fatal("stored representation cannot be decoded")
		}
		inner, ok := env["value"].(map[string]any)
		if !ok {
			t.Fatal("stored envelope missing value")
		}
		inner["title"] = "wrong"
		env["sampled_before_ms"] = time.Now().UnixMilli()
		switch invalid {
		case "", "{}", probe.Marker:
			env = nil
		case "format":
			env["format"] = 2
		case "key":
			env["key"] = key(2)
		case "unknown_envelope":
			env["unknown"] = "private"
		case "id", "space_id":
			inner[invalid] = 2
		case "visibility", "locale":
			inner[invalid] = "private"
		case "unknown_value":
			inner["unknown"] = "private"
		case "title":
			delete(inner, "title")
		case "revision":
			inner["revision"] = 0
		case "old":
			env["sampled_before_ms"] = time.Now().UnixMilli() - 1949
		case "future":
			env["sampled_before_ms"] = time.Now().UnixMilli() + 60000
		}
		if env != nil {
			encoded, err := json.Marshal(env)
			if err != nil {
				t.Fatal("fixture encoding failed")
			}
			value = string(encoded)
			if invalid == "oversized" {
				value += strings.Repeat(" ", 4097-len(value))
			}
		}
		if op.Set(ctx, key(1), value, time.Minute).Err() != nil {
			t.Fatal("fixture SET failed")
		}
		before := reads(t, observer)
		request(ctx, api, display, item(1)).expect(t, 200, representation(1))
		if reads(t, observer) != before+1 {
			t.Fatal("invalid entry did not use authoritative data")
		}
		request(ctx, replica, display, item(1)).expect(t, 200, representation(1))
		if reads(t, observer) != before+1 {
			t.Fatal("invalid or oversized entry was not repaired into a warm cache hit")
		}
		time.Sleep(55 * time.Millisecond)
	}
	body := change(1, 1, 100, "revised")
	request(ctx, replica, rename, body).expect(t, 200, `{"revision":2}`)
	if !errors.Is(op.Get(ctx, key(1)).Err(), redis.Nil) {
		t.Fatal("successful new write did not delete the display")
	}
	request(ctx, api, display, item(1)).expect(t, 200, `{"title":"revised","revision":2}`)
	current, err := op.Get(ctx, key(1)).Result()
	if err != nil {
		t.Fatal("missing new display")
	}
	request(ctx, replica, rename, body).expect(t, 200, `{"revision":2}`)
	request(ctx, api, rename, change(1, 1, 101, "rejected")).expect(t, 409, "conflict")
	if after, err := op.Get(ctx, key(1)).Result(); err != nil || after != current {
		t.Fatal("replay or conflict invalidated the fresh display")
	}
	checkACL(t, op)
}

func TestCacheDenied(t *testing.T) {
	op := operator(t)
	dto := fmt.Sprintf(`{"format":1,"key":%q,"sampled_before_ms":%d,"value":{"id":1,"space_id":1,"visibility":"public","locale":"ru","revision":2,"title":"revised"}}`, key(1), time.Now().UnixMilli())
	if op.Set(t.Context(), key(1), dto, time.Minute).Err() != nil {
		t.Fatal("missing warm denial control")
	}
	request(t.Context(), api, display, item(1)).expect(t, 403, "forbidden")
	request(t.Context(), replica, display, "{").expect(t, 403, "forbidden")
}

func TestRevoked(t *testing.T) {
	conn, err := net.DialTimeout("tcp4", "127.0.0.1:8080", time.Second)
	if err != nil {
		t.Fatal("display endpoint unavailable")
	}
	defer conn.Close()
	if conn.SetDeadline(time.Now().Add(2*time.Second)) != nil {
		t.Fatal("cannot bound test connection")
	}
	body := item(1)
	if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nContent-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", display, len(body)); err != nil {
		t.Fatal("cannot send display headers")
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil || resp.StatusCode != http.StatusContinue {
		t.Fatal("display did not admit request to body decoding")
	}
	resp.Body.Close()
	if err := os.WriteFile("/grant", []byte("closed"), 0o600); err != nil {
		t.Fatal("cannot revoke fixture permission")
	}
	if _, err := conn.Write([]byte(body)); err != nil {
		t.Fatal("cannot complete request")
	}
	resp, err = http.ReadResponse(reader, nil)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatal("permission changed during request but display was served")
	}
	resp.Body.Close()
}

func TestCacheWriteFailure(t *testing.T) {
	ctx := t.Context()
	op := operator(t)
	request(ctx, api, display, item(75)).expect(t, 200, representation(75))
	old, err := op.Get(ctx, key(75)).Result()
	if err != nil {
		t.Fatal("missing initial fill")
	}
	if op.Do(ctx, "ACL", "SETUSER", "notes_display", "-del", "-set").Err() != nil {
		t.Fatal("could not withhold cache writes")
	}
	defer func() {
		if op.Do(ctx, "ACL", "SETUSER", "notes_display", "+del", "+set").Err() != nil || op.Do(ctx, "ACL", "LOG", "RESET").Err() != nil {
			t.Error("could not restore cache writes")
		}
	}()
	req := change(75, 1, 75, "owner")
	request(ctx, replica, rename, req).expect(t, 200, `{"revision":2}`)
	request(ctx, api, "/v1/notes/get", item(75)).expect(t, 200, `{"title":"owner","revision":2}`)
	if got, err := op.Get(ctx, key(75)).Result(); err != nil || got != old {
		t.Fatal("expected a retained old snapshot after denied DEL")
	}
	if !op.Expire(ctx, key(75), time.Minute).Val() {
		t.Fatal("could not retain old entry for the age test")
	}
	var record struct {
		Sample int64 `json:"sampled_before_ms"`
	}
	if json.Unmarshal([]byte(old), &record) != nil || record.Sample <= 0 {
		t.Fatal("expected original sample")
	}
	time.Sleep(time.Until(time.UnixMilli(record.Sample + 1949)))
	request(ctx, api, display, item(75)).expect(t, 200, `{"title":"owner","revision":2}`)
	if value, err := op.Get(ctx, key(75)).Result(); err != nil || value != old {
		t.Fatal("expected denied SET")
	}
	request(ctx, replica, rename, req).expect(t, 200, `{"revision":2}`)
	entries, err := op.Do(ctx, "ACL", "LOG", 10).Slice()
	if err != nil || len(entries) != 2 {
		t.Fatal("expected only the two deliberate cache denials")
	}
}

func TestPause(t *testing.T) {
	ctx := t.Context()
	op := operator(t)
	observer := session(t, "postgres")
	for _, id := range []int{2, 3} {
		request(ctx, api, display, item(id)).expect(t, 200, representation(id))
	}
	before := reads(t, observer)
	if op.ClientPause(ctx, 230*time.Millisecond).Err() != nil {
		t.Fatal("could not pause cache")
	}
	request(ctx, api, display, item(2)).expect(t, 200, representation(2))
	if reads(t, observer) != before+1 {
		t.Fatal("paused read did not use exactly one authoritative fallback")
	}
	if op.Ping(ctx).Err() != nil {
		t.Fatal("cache did not resume")
	}
	request(ctx, api, display, item(3)).expect(t, 200, representation(3))
	request(ctx, api, display, item(2)).expect(t, 200, representation(2))
	if reads(t, observer) != before+1 {
		t.Fatal("source fallback masked interleaved cache replies")
	}
	checkACL(t, op)
}

func TestCacheRecovery(t *testing.T) {
	op := operator(t)
	ctx := t.Context()
	observer := session(t, "postgres")
	waitCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for i, endpoint := range []string{api, replica} {
		id := 81 + i
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			before := reads(t, observer)
			request(ctx, endpoint, display, item(id)).expect(t, 200, representation(id))
			if reads(t, observer) != before+1 {
				t.Fatal("expected one source read per cold request during recovery")
			}
			if op.PTTL(ctx, key(id)).Val() > 0 {
				return struct{}{}, nil
			}
			return struct{}{}, errors.New("application connection pool did not recover")
		}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatal(err)
		}
		get(ctx, endpoint, "/readyz").expect(t, 200, "")
	}
	if op.Exists(ctx, key(80)).Val() != 0 {
		t.Fatal("recovery control was already warm")
	}
	before := reads(t, observer)
	request(ctx, api, display, item(80)).expect(t, 200, representation(80))
	if op.PTTL(ctx, key(80)).Val() <= 0 {
		t.Fatal("process did not resume filling cache")
	}
	execSQL(t, observer, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	request(ctx, replica, display, item(80)).expect(t, 200, representation(80))
	execSQL(t, observer, "ROLLBACK")
	if reads(t, observer) != before+1 {
		t.Fatal("cache hits did not recover across replicas")
	}
	checkACL(t, op)
}

func TestCacheOnly(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	op := operator(t)
	if !errors.Is(op.Get(ctx, key(1)).Err(), redis.Nil) {
		t.Fatal("expected cold key")
	}
	request(ctx, api, display, item(1)).expect(t, 200, `{"title":"local","revision":1}`)
	if op.PTTL(ctx, key(1)).Val() <= 0 {
		t.Fatal("missing real Valkey display")
	}
	request(ctx, api, display, item(1)).expect(t, 200, `{"title":"local","revision":1}`)
	request(ctx, api, "/v1/notes/get", item(2)).expect(t, 404, "not_found")
	request(ctx, api, rename, change(1, 1, 1, "not allowed")).expect(t, 404, "not_found")
	checkACL(t, op)
}

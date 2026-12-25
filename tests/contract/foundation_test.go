package contract_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
)

const (
	free      = `{"source":"local","tier":"free","amount_cents":0}`
	freeReply = `{"source":"local","tier":"free","amount_cents":0,"rate_bps":0,"fee_cents":0}`
	paid      = `{"source":"remote","tier":"priority","amount_cents":12345}`
	paidReply = `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`
)

func TestFoundation(t *testing.T) {
	t.Parallel()
	bin := build(t, "standalone")
	t.Run("standaloneBind", func(t *testing.T) { checkStandaloneBind(t, bin) })
	standalone := address(t)
	start(t, bin, standalone, "")
	checkStandalone := func(t *testing.T) {
		t.Helper()
		awaitReady(t, standalone, 200)
		send(request(t, standalone, "POST", "/v1/double", `{"value":5}`)).check(t, 200, `{"result":10}`)
	}
	t.Run("standalone", checkStandalone)
	rates := build(t, "rates")
	t.Run("rates", func(t *testing.T) {
		t.Parallel()
		addr := address(t)
		start(t, rates, addr, "")
		checkRPC(t, addr)
	})
	t.Run("quotes", func(t *testing.T) {
		quotes := build(t, "quotes")
		t.Run("invalidStartup", func(t *testing.T) { checkInvalidStartup(t, quotes) })
		t.Run("services", func(t *testing.T) {
			reserved := listen(t)
			rpc, api := reserved.Addr().String(), address(t)
			reserved.Close()
			gateway := start(t, quotes, api, rpc)
			checkOutage := func(t *testing.T) {
				t.Helper()
				awaitReady(t, api, 503)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				send(quote(t, api, paid).WithContext(ctx)).check(t, 503, "unavailable")
				send(quote(t, api, free)).check(t, 200, freeReply)
				checkStandalone(t)
			}
			t.Run("peerAbsent", checkOutage)
			server := start(t, rates, rpc, "")
			awaitReady(t, api, 200)

			const untrusted = "4bf92f3577b34da6a3ce929d0e0e4736"
			req := quote(t, api, paid)
			req.Header.Set("Traceparent", "00-"+untrusted+"-00f067aa0ba902b7-01")
			req.Header.Set("Tracestate", "test="+marker)
			req.Header.Set("Baggage", "test="+marker)
			res := send(req)
			res.check(t, 200, paidReply)
			parts := strings.Split(res.Header.Get("Traceparent"), "-")
			if len(parts) != 4 || len(parts[1]) != 32 || parts[1] == untrusted || parts[3] != "00" {
				t.Fatal("expected a fresh unsampled HTTP trace")
			}
			trace := parts[1]
			t.Run("http", func(t *testing.T) { checkHTTP(t, api) })

			server.wait(t)
			t.Run("peerLost", func(t *testing.T) {
				checkOutage(t)
				for range 32 {
					send(quote(t, api, paid)).check(t, 503, "unavailable")
				}
				send(quote(t, api, free)).check(t, 200, freeReply)
			})
			start(t, rates, rpc, "")
			t.Run("peerRecovered", func(t *testing.T) {
				awaitReady(t, api, 200)
				for range 16 {
					send(quote(t, api, paid)).check(t, 200, paidReply)
				}
			})
			gateway.signal(t)
			awaitReady(t, api, 503)
			send(quote(t, api, free)).check(t, 503, "unavailable")
			gateway.wait(t)
			if gateway.span(t, trace) == server.span(t, trace) {
				t.Error("Quotes and Rates reused the same span")
			}
		})
		t.Parallel()
		t.Run("controlledPeer", func(t *testing.T) { checkPeer(t, quotes) })
	})
}

func quote(t *testing.T, addr, body string) *http.Request {
	t.Helper()
	return request(t, addr, "POST", "/v1/quotes", body)
}

func checkHTTP(t *testing.T, addr string) {
	send(quote(t, addr, `{"tier":"free","amount_cents":0}`)).check(t, 400, "invalid_request")
	send(quote(t, addr, `{"source":"local","tier":"free","amount_cents":0,"private":"`+marker+`"}`)).check(t, 400, "invalid_request")
	send(request(t, addr, "GET", "/"+marker, "")).check(t, 404, "not_found")
	send(request(t, addr, "GET", "/v1/quotes?token="+marker, "")).check(t, 405, "method_not_allowed")
}

func checkRPC(t *testing.T, addr string) {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := ratesv1.NewRatesServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+marker)
	for _, tc := range []struct {
		tier *string
		want codes.Code
	}{
		{new(marker), codes.InvalidArgument},
		{new(strings.Repeat(marker, 200)), codes.ResourceExhausted},
	} {
		_, err := client.GetRate(ctx, &ratesv1.GetRateRequest{Tier: tc.tier}, grpc.WaitForReady(true))
		if status.Code(err) != tc.want || strings.Contains(err.Error(), marker) {
			t.Fatalf("want safe %s, got %v", tc.want, err)
		}
	}
	tier := "priority"
	reply, err := client.GetRate(ctx, &ratesv1.GetRateRequest{Tier: &tier})
	if err != nil || reply.GetTier() != tier || reply.GetRateBps() != 250 {
		t.Fatalf("expected a valid rate after rejected inputs, got %v: %v", reply, err)
	}
}

//go:build integration

package pgtest

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestGateHoldReleaseRepeatAndDrop(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	var echoWG sync.WaitGroup
	echoWG.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			echoWG.Go(func() {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(c, c)
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		echoWG.Wait()
	})

	cluster := &Cluster{address: ln.Addr().String(), dir: t.TempDir()}
	gate := cluster.Gate(t, "test_app")
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", gate.Config.Address)
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	roundTrip := func(msg string) string {
		t.Helper()
		if _, err := conn.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatal(err)
		}
		return string(buf)
	}

	if got := roundTrip("pass1"); got != "pass1" {
		t.Fatalf("got %q, want pass1", got)
	}

	gate.Hold()
	gotCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	defer func() {
		gate.Drop()
		_ = conn.Close()
		wg.Wait()
	}()
	wg.Go(func() {
		if _, err := conn.Write([]byte("held1")); err != nil {
			errCh <- err
			return
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(conn, buf); err != nil {
			errCh <- err
			return
		}
		gotCh <- string(buf)
	})
	gate.Wait(t)
	select {
	case got := <-gotCh:
		t.Fatalf("reply passed while held: %q", got)
	default:
	}
	gate.Release()
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	case got := <-gotCh:
		if got != "held1" {
			t.Fatalf("got %q, want held1", got)
		}
	}

	if got := roundTrip("pass2"); got != "pass2" {
		t.Fatalf("after Release got %q, want pass2", got)
	}

	gate.Hold()
	wg.Go(func() {
		if _, err := conn.Write([]byte("held2")); err != nil {
			errCh <- err
			return
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(conn, buf); err != nil {
			errCh <- err
			return
		}
		gotCh <- string(buf)
	})
	gate.Wait(t)
	gate.Release()
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	case got := <-gotCh:
		if got != "held2" {
			t.Fatalf("second hold got %q, want held2", got)
		}
	}

	gate.Hold()
	wg.Go(func() {
		_, _ = conn.Write([]byte("drop1"))
		buf := make([]byte, 5)
		_, err := io.ReadFull(conn, buf)
		errCh <- err
	})
	gate.Wait(t)
	gate.Drop()
	wg.Wait()
	if err := <-errCh; err == nil {
		t.Fatal("expected dropped connection to return error")
	}
}

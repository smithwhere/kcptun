package main

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/smithwhere/kcptun/internal/smux"
)

func TestSweepSessionsReleasesReferences(t *testing.T) {
	now := time.Now()
	expired, active, closed := testSession(t), testSession(t), testSession(t)
	closed.Close()
	all := []timedSession{
		{expired, now},
		{active, now.Add(time.Minute)},
		{closed, now.Add(time.Minute)},
	}
	live := sweepSessions(all, now)
	if len(live) != 1 || live[0].session != active || active.IsClosed() || !expired.IsClosed() {
		t.Fatal("sweep did not preserve only the active session")
	}
	for _, item := range all[len(live):] {
		if item.session != nil {
			t.Fatal("discarded slice tail still holds a session")
		}
	}
	if left := sweepSessions(live, now.Add(time.Minute)); len(left) != 0 || all[0].session != nil || !active.IsClosed() {
		t.Fatal("final expired session was retained")
	}
}

func TestSweepSessionsDrainsActiveStreams(t *testing.T) {
	a, b := net.Pipe()
	client, err := smux.Client(a, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := smux.Server(b, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	out, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	in, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	now := time.Now()
	live := sweepSessions([]timedSession{{client, now}}, now)
	if len(live) != 1 || client.IsClosed() {
		t.Fatal("active session expired")
	}
	in.SetReadDeadline(now.Add(2 * time.Second))
	if _, err := out.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	var buf [2]byte
	if _, err := io.ReadFull(in, buf[:]); err != nil || string(buf[:]) != "ok" {
		t.Fatalf("after expiry: %q, %v", buf, err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if len(sweepSessions(live, now.Add(time.Second))) != 0 || !client.IsClosed() {
		t.Fatal("drained session still alive")
	}
}

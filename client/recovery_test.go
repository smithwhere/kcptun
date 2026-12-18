package main

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

type recoveryHint struct {
	cold, missing bool
	streams       int
	budget        time.Duration
}

func (s *recoveryHint) IdleForProbe() bool { return s.streams == 0 }
func (s *recoveryHint) Cold() bool         { return s.cold }
func (s *recoveryHint) PeerMissing(_ context.Context, budget time.Duration) bool {
	s.budget = budget
	return s.missing
}
func TestRenewalGuard(t *testing.T) {
	var g renewalGuard
	now := time.Now()
	s := &recoveryHint{streams: 1}
	check := func(want renewalDecision, budget time.Duration) {
		t.Helper()
		s.budget = -1
		got := g.decide(context.Background(), s, now)
		if got != want || s.budget != budget {
			t.Fatalf("decision %d budget %v, want %d %v", got, s.budget, want, budget)
		}
	}
	const quick = 5 * time.Millisecond
	check(reuseSession, quick)
	s.streams = 0
	check(reuseSession, 30*time.Millisecond)
	s.streams = 1
	s.cold = true
	check(refreshIdle, -1)
	done := make(chan bool, 1)
	g.done = done
	check(reuseSession, quick)
	g.next = now.Add(30 * time.Second)
	done <- false
	check(reuseSession, quick)
	s.missing = true
	check(replaceMissing, quick)
	done <- true
	g.done = done
	check(replaceMissing, 0)
	s.missing = false
	check(reuseSession, 0)
	now = now.Add(recoveryGrace)
	check(reuseSession, quick)
}

type simulatedLoss struct {
	net.Conn
	stalled bool
}

func (s *simulatedLoss) PeerMissing(context.Context, time.Duration) bool { return true }
func (s *simulatedLoss) Stalled() bool                                   { return s.stalled }

func TestDetachOnlyCurrentStalledSession(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	a, b := net.Pipe()
	defer b.Close()
	conn := &simulatedLoss{Conn: a}
	old, err := smux.Client(conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	slot := timedSession{session: old}
	if detachMissing(ctx, &mu, &slot, old) {
		t.Fatal("detached after progress")
	}
	conn.stalled = true
	current := testSession(t)
	slot.session = current
	if detachMissing(ctx, &mu, &slot, old) || slot.session != current {
		t.Fatal("race evicted replacement")
	}
	slot.session = old
	if !detachMissing(ctx, &mu, &slot, old) || slot.session != nil || old.IsClosed() {
		t.Fatal("bad grace period")
	}
}

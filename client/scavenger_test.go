package main

import (
	"testing"
	"time"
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

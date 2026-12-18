package main

import (
	"context"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

// Accessed under the dial slot lock. Only one healthy conversation per slot
// may be draining. During a known mapping change verify a second change
// before sending bytes. A busy send queue is never checked.
type renewalGuard struct {
	next, transition time.Time
	done             <-chan bool
}

const recoveryGrace = 12 * time.Second

type reusableSession interface {
	IdleForProbe() bool
	Cold() bool
	PeerMissing(context.Context, time.Duration) bool
}

// A speculative renewal may fall back to the original session on local
// dial pressure. A confirmed state loss must never take that fallback.
type renewalDecision uint8

const (
	reuseSession renewalDecision = iota
	refreshIdle
	replaceMissing
)

func (g *renewalGuard) decide(ctx context.Context, s reusableSession, now time.Time) renewalDecision {
	if g.done != nil {
		select {
		case lost := <-g.done:
			g.done = nil
			if lost {
				g.transition = now.Add(recoveryGrace)
			}
		default:
		}
	}
	// A stream waiting for the peer's FIN may outlive a server restart.
	// Give the continuity check the same slack as an empty session.
	budget := 5 * time.Millisecond
	if s.Cold() {
		if now.Before(g.transition) {
			budget = 0 // normal probe timeout during a known path change
		} else if g.done == nil && !now.Before(g.next) {
			return refreshIdle
		}
	}
	if budget > 0 && s.IdleForProbe() {
		budget = 30 * time.Millisecond
	}
	if s.PeerMissing(ctx, budget) {
		return replaceMissing
	}
	return reuseSession
}

func (g *renewalGuard) retire(old *smux.Session, period time.Duration, decision renewalDecision) {
	if decision == replaceMissing {
		g.transition = time.Now().Add(recoveryGrace)
		go drainRetired(old, true)
		return
	}
	done := make(chan bool, 1)
	g.next, g.done = time.Now().Add(max(period, 30*time.Second)), done
	go func() {
		missing := old.PeerMissing(context.Background(), 0)
		if missing {
			done <- true
		}
		drainRetired(old, missing)
		if !missing {
			done <- false
		}
	}()
}

// A port can return before a retransmission. Allow a grace period and
// require another independent response from a peer with no previous state.
// A timeout, a slow reader, or an unchanged zero window is not proof.
func drainRetired(session *smux.Session, missing bool) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	checkAfter := time.Now().Add(recoveryGrace)
	for {
		select {
		case <-session.CloseChan():
			return
		case now := <-ticker.C:
			if session.NumStreams() == 0 && (missing || !session.PendingOutput()) {
				session.Close()
				return
			}
			if now.Before(checkAfter) {
				continue
			}
			if (missing || session.Stalled()) && session.PeerMissing(context.Background(), 0) {
				if missing {
					session.Close()
					return
				}
				missing = true
			} else {
				missing = false
			}
			checkAfter = now.Add(2 * time.Second)
		}
	}
}

// Do not evict a replacement published while checking the old session.
// The old socket gets the same grace period as an on-demand replacement.
func detachMissing(ctx context.Context, mu *sync.Mutex, slot *timedSession, old *smux.Session) bool {
	if !old.PeerMissing(ctx, 0) || !mu.TryLock() {
		return false
	}
	defer mu.Unlock()
	if ctx.Err() != nil || slot.session != old || !old.Stalled() {
		return false
	}
	*slot = timedSession{}
	go drainRetired(old, true)
	return true
}

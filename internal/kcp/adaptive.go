package kcp

import (
	"time"

	"golang.org/x/time/rate"
)

// sendControl belongs to one session and is protected by UDPSession.mu.
// A listener shares its socket with many peers. Never treat socket-wide
// overflow counts or process-wide SNMP counters as loss for one peer.
type sendControl struct {
	next        time.Time
	una         uint32
	retransmits uint64
	queueDrop   bool
	maxWindow   uint32        // zero when the user selected a fixed send window
	pacer       *rate.Limiter // nil when the user selected a rate (including zero)
	speed, peak uint32
	unlimited   bool
}

const minAutoRate = 1 << 20

// EnableAdaptiveSend runs after socket and KCP setup. budget is the smaller
// local socket buffer in bytes. Return the initial window and bytes/second
// (zero denotes an unlimited healthy rate). No timers or workers are added.
func (s *UDPSession) EnableAdaptiveSend(budget, mtu int, window, pacing bool) (uint32, uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.kcp
	if budget <= 0 || mtu <= 0 || mtu > mtuLimit || (!window && !pacing) {
		return k.snd_wnd, 0
	}
	a := &sendControl{next: time.Now().Add(100 * time.Millisecond), una: k.snd_una, retransmits: k.retransmits}
	s.adaptive = a
	if window {
		// Leave room for kernel accounting, parity and control traffic.
		a.maxWindow = min(k.snd_wnd, uint32(max(4, budget/(3*mtu))))
		k.snd_wnd = a.maxWindow
	}
	if pacing {
		// Start small sockets at roughly one buffer per 8 ms. A healthy
		// socket of at least 1 MiB keeps its uncapped fast path. Use a
		// finite starting point if that connection needs to back off.
		a.unlimited = budget >= 1<<20
		a.peak = uint32(max(minAutoRate, min(budget, 1<<23)*128))
		a.speed = a.peak
		packets := min(maxBatchSize, max(1, budget/(6*mtuLimit)))
		a.pacer = rate.NewLimiter(a.limit(), packets*mtuLimit)
		s.rateLimiter.Store(a.pacer)
		if !a.unlimited {
			return k.snd_wnd, a.speed
		}
	}
	return k.snd_wnd, 0
}

func (a *sendControl) limit() rate.Limit {
	if a.unlimited && a.speed == a.peak {
		return rate.Inf
	}
	return rate.Limit(a.speed)
}

// Sample on the existing KCP update clock, at most once per two RTTs
// (100 ms to 1 s). Cut once per lossy interval. Only ACK progress permits
// additive recovery, so an idle socket never earns a burst of new credit.
func (s *UDPSession) adjustSend(now time.Time) {
	a, k := s.adaptive, s.kcp
	if a == nil || now.Before(a.next) {
		return
	}
	a.next = now.Add(min(time.Second, max(100*time.Millisecond, 2*time.Duration(k.rx_srtt)*time.Millisecond)))
	loss := a.queueDrop || k.retransmits != a.retransmits
	progress := k.snd_una != a.una
	a.queueDrop, a.retransmits, a.una = false, k.retransmits, k.snd_una
	if !loss && !progress {
		return
	}
	if a.maxWindow > 0 {
		if loss {
			k.snd_wnd = max(min(4, a.maxWindow), k.snd_wnd/2)
		} else {
			k.snd_wnd = min(a.maxWindow, k.snd_wnd+max(1, a.maxWindow/16))
		}
	}
	if a.pacer != nil {
		prev := a.speed
		if loss {
			a.speed = max(minAutoRate, a.speed/2)
		} else {
			a.speed = min(a.peak, a.speed+a.peak/16)
		}
		if prev != a.speed {
			// Keep existing credit and outstanding reservations.
			a.pacer.SetLimitAt(now, a.limit())
		}
	}
}

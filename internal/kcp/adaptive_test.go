package kcp

import (
	"math"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func TestAdaptiveFeedbackAndRecovery(t *testing.T) {
	now := time.Now()
	s := &UDPSession{kcp: NewKCP(1, nil)}
	s.SetWindowSize(128, 512)
	w, r := s.EnableAdaptiveSend(128<<10, 1350, true, true)
	if w != 32 || r != 16<<20 || s.kcp.rcv_wnd != 512 {
		t.Fatalf("unexpected initial settings: %d, %d", w, r)
	}
	p := s.rateLimiter.Load().(*rate.Limiter)
	if p.Burst() < mtuLimit || p.Burst() >= maxBatchSize*mtuLimit {
		t.Fatalf("unexpected burst %d", p.Burst())
	}
	// Force a real timeout in KCP. No global SNMP sample drives this session.
	s.kcp.output = func([]byte, int) {}
	s.kcp.NoDelay(1, 10, 2, 1)
	s.kcp.Send([]byte("lost"))
	s.kcp.flush(IKCP_FLUSH_FULL)
	for seg := range s.kcp.snd_buf.ForEach {
		seg.resendts = currentMs() - 1
	}
	s.kcp.flush(IKCP_FLUSH_FULL)
	s.adjustSend(now.Add(time.Second))
	if s.kcp.snd_wnd != w/2 || p.Limit() != rate.Limit(r/2) {
		t.Fatal("retransmission did not reduce the window and pacing rate")
	}
	s.adjustSend(now.Add(2 * time.Second))
	if s.kcp.snd_wnd != w/2 || p.Limit() != rate.Limit(r/2) {
		t.Fatal("idle session recovered without ACKs")
	}
	s.kcp.snd_una++
	s.adjustSend(now.Add(3 * time.Second))
	if s.kcp.snd_wnd <= w/2 || s.kcp.snd_wnd >= w || p.Limit() <= rate.Limit(r/2) || p.Limit() >= rate.Limit(r) {
		t.Fatal("expected gradual recovery")
	}
	for i := 4; i < 35; i++ {
		s.kcp.snd_una++
		s.adjustSend(now.Add(time.Duration(i) * time.Second))
	}
	if s.kcp.snd_wnd != w || p.Limit() != rate.Limit(r) {
		t.Fatal("did not return to initial limits")
	}
}

func TestAdaptiveBoundsAndOverrides(t *testing.T) {
	for _, tc := range []struct{ win, pace bool }{{true, false}, {false, true}, {false, false}, {true, true}} {
		s := &UDPSession{kcp: NewKCP(1, nil), chPostProcessing: make(chan sendRequest)}
		s.SetWindowSize(777, 800)
		s.SetRateLimit(123456)
		s.EnableAdaptiveSend(128<<10, 1350, tc.win, tc.pace)
		p := s.rateLimiter.Load().(*rate.Limiter)
		for i := 1; i < 20; i++ {
			s.enqueuePostProcessing(sendRequest{buffer: defaultBufferPool.Get()})
			s.adjustSend(time.Now().Add(time.Duration(i) * time.Second))
		}
		if (!tc.win && s.kcp.snd_wnd != 777) || (!tc.pace && p.Limit() != 123456) {
			t.Fatalf("manual option overridden %+v: %d %v", tc, s.kcp.snd_wnd, p.Limit())
		}
		if tc.win && s.kcp.snd_wnd != 4 || tc.pace && p.Limit() != 1<<20 {
			t.Fatalf("wrong lower bound %+v: %d %v", tc, s.kcp.snd_wnd, p.Limit())
		}
	}
}

func TestAdaptiveLargeSocketAndExplicitDisable(t *testing.T) {
	s := &UDPSession{kcp: NewKCP(1, nil)}
	s.SetRateLimit(0)
	s.SetWindowSize(128, 512)
	w, r := s.EnableAdaptiveSend(math.MaxInt32, 50, true, true)
	if w != 128 || r != 0 || s.rateLimiter.Load().(*rate.Limiter).Limit() != rate.Inf {
		t.Fatal("unexpected restriction on a healthy large socket")
	}
	s.SetRateLimit(0)
	s.SetWindowSize(13, 42)
	s.kcp.retransmits++
	s.adjustSend(time.Now().Add(time.Second))
	if s.kcp.snd_wnd != 13 || s.kcp.rcv_wnd != 42 || s.rateLimiter.Load().(*rate.Limiter).Limit() != rate.Inf {
		t.Fatal("later manual overrides were lost")
	}
}

func TestAdaptiveIsolationAndCooldown(t *testing.T) {
	newSession := func() *UDPSession {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(4<<20, 1350, true, true)
		return s
	}
	s, peer := newSession(), newSession()
	now := time.Now().Add(time.Second)
	s.kcp.rx_srtt = 150
	s.kcp.retransmits++
	s.adjustSend(now)
	peer.adjustSend(now)
	if s.kcp.snd_wnd != 64 || s.adaptive.pacer.Limit() != 256<<20 || peer.kcp.snd_wnd != 128 || peer.adaptive.pacer.Limit() != rate.Inf {
		t.Fatal("loss was not isolated to one session")
	}
	s.kcp.retransmits++
	s.adjustSend(now.Add(290 * time.Millisecond))
	if s.kcp.snd_wnd != 64 {
		t.Fatal("backed off twice within two RTTs")
	}
	s.adjustSend(now.Add(300 * time.Millisecond))
	if s.kcp.snd_wnd != 32 {
		t.Fatal("missed loss during cooldown")
	}
	for n := 1; n <= 17; n++ {
		s.kcp.snd_una++
		s.adjustSend(now.Add(time.Duration(n) * time.Second))
	}
	if s.kcp.snd_wnd != 128 || s.adaptive.pacer.Limit() != rate.Inf {
		t.Fatal("healthy large socket did not regain unlimited pacing")
	}
}

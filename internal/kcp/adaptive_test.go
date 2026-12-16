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
	p := s.rateLimiter.Load()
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

func TestAdaptiveRetrySignals(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		acked                uint32
		ackRetries, timeouts uint64
		drop, backoff        bool
	}{
		{"isolated", 285, 1, 0, false, false},
		{"boundary", 64, 2, 0, false, false},
		{"dense", 63, 2, 0, false, true},
		{"stalled", 0, 1, 0, false, true},
		{"timeout", 285, 1, 1, false, true},
		{"local drop", 285, 1, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k}
			s.SetWindowSize(128, 512)
			// Cross a sequence number wrap and ignore pre-activation retries.
			k.snd_una = math.MaxUint32 - 10
			k.retransmits, k.ackRetries = 7, 4
			w, speed := s.EnableAdaptiveSend(128<<10, 1350, true, true)
			p := s.rateLimiter.Load()
			k.snd_una += tc.acked
			k.retransmits += tc.ackRetries + tc.timeouts
			k.ackRetries += tc.ackRetries
			k.update_ack(1)
			s.adaptive.queueDrop = tc.drop
			now := s.adaptive.next
			s.adjustSend(now)
			if tc.backoff {
				w, speed = w/2, speed/2
			}
			if k.snd_wnd != w || p.Limit() != rate.Limit(speed) {
				t.Fatalf("window=%d rate=%v, want %d and %d", k.snd_wnd, p.Limit(), w, speed)
			}
			k.snd_una += 2 * w
			k.update_ack(1)
			s.adjustSend(now.Add(time.Millisecond))
			if k.snd_wnd != w || p.Limit() != rate.Limit(speed) {
				t.Fatal("probed during cooldown")
			}
			s.adjustSend(s.adaptive.next)
			if k.snd_wnd < 32 || p.Limit() < 16<<20 {
				t.Fatal("two clean windows did not restore initial limits")
			}
		})
	}
}

func TestAdaptiveACKRetries(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(1, 10, 2, 1)
	for range 3 {
		k.Send([]byte("data"))
	}
	k.flush(IKCP_FLUSH_FULL)
	for seg := range k.snd_buf.ForEach {
		seg.fastack = seg.sn // one timeout, one early retry and one fast retry
		seg.resendts = currentMs() - 1
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.retransmits != 3 || k.ackRetries != 2 {
		t.Fatalf("total retries=%d, ACK-driven=%d", k.retransmits, k.ackRetries)
	}
}

func TestAdaptiveACKClock(t *testing.T) {
	acks := 0
	k := NewKCP(1, func([]byte, int) { acks++ })
	s := &UDPSession{kcp: k}
	s.SetMtu(1350)
	s.SetWindowSize(128, 512)
	w, _ := s.EnableAdaptiveSend(208<<10, 1350, true, true)
	if w != 52 {
		t.Fatalf("unexpected initial window %d", w)
	}
	push := func(immediate bool) {
		seg := segment{conv: k.conv, cmd: IKCP_CMD_PUSH, sn: k.rcv_nxt, wnd: 512}
		buf := make([]byte, IKCP_OVERHEAD)
		seg.encode(buf)
		if ret := k.Input(buf, IKCP_PACKET_REGULAR, immediate); ret != 0 {
			t.Fatalf("input returned %d", ret)
		}
	}
	for range w/2 - 1 {
		push(false)
	}
	if acks != 0 {
		t.Fatal("flushed before half a window")
	}
	push(false)
	if acks != 1 {
		t.Fatal("waiting for the KCP timer with half a window pending")
	}
	push(true)
	if acks != 2 {
		t.Fatal("immediate ACK setting ignored")
	}
	s.SetRateLimit(0)
	for range w {
		push(false)
	}
	if acks != 2 {
		t.Fatal("manual pacing kept the shorter ACK batch")
	}
	s.EnableAdaptiveSend(208<<10, 1350, true, true)
	s.SetWindowSize(64, 512)
	if k.ackBatch != 0 {
		t.Fatal("manual window kept the shorter ACK batch")
	}
}

func TestAdaptiveEarlyWindowProbe(t *testing.T) {
	for _, tc := range []struct {
		budget int
		rtt    int32
		rounds uint32
	}{
		{128 << 10, 40, 1}, // paced flight window
		{1 << 20, 1, 2},    // uncapped short path
	} {
		k := NewKCP(1, nil)
		s := &UDPSession{kcp: k}
		s.SetWindowSize(1024, 1024)
		w, _ := s.EnableAdaptiveSend(tc.budget, 1350, true, true)
		p := s.rateLimiter.Load()
		limit, burst := p.Limit(), p.Burst()
		now := s.adaptive.next.Add(-time.Millisecond)
		k.snd_una += tc.rounds*w - 1
		k.update_ack(tc.rtt)
		s.adjustSend(now)
		if k.snd_wnd != w {
			t.Fatalf("premature window probe with budget %d", tc.budget)
		}
		k.snd_una++
		s.adjustSend(now)
		if k.snd_wnd != 2*w || p.Limit() != limit || p.Burst() != burst {
			t.Fatalf("budget %d: window=%d rate=%v burst=%d", tc.budget, k.snd_wnd, p.Limit(), p.Burst())
		}
		if limit == rate.Inf {
			k.snd_una += 4 * w
			k.update_ack(tc.rtt)
			s.adjustSend(s.adaptive.next)
			if k.snd_wnd != 2*w {
				t.Fatal("uncapped probe exceeded twice the initial window")
			}
		}
	}
}

func TestAdaptiveBoundsAndOverrides(t *testing.T) {
	for _, tc := range []struct{ win, pace bool }{{true, false}, {false, true}, {false, false}, {true, true}} {
		s := &UDPSession{kcp: NewKCP(1, nil), chPostProcessing: make(chan sendRequest)}
		s.SetWindowSize(777, 800)
		s.SetRateLimit(123456)
		s.EnableAdaptiveSend(128<<10, 1350, tc.win, tc.pace)
		p := s.rateLimiter.Load()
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
	if w != 128 || r != 0 || s.rateLimiter.Load().Limit() != rate.Inf {
		t.Fatal("unexpected restriction on a healthy large socket")
	}
	s.SetRateLimit(0)
	s.SetWindowSize(13, 42)
	s.kcp.retransmits++
	s.adjustSend(time.Now().Add(time.Second))
	if s.kcp.snd_wnd != 13 || s.kcp.rcv_wnd != 42 || s.rateLimiter.Load().Limit() != rate.Inf {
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

func TestAdaptivePacedFlightWindow(t *testing.T) {
	s := &UDPSession{kcp: NewKCP(1, nil)}
	s.SetWindowSize(1024, 1024)
	s.fecEncoder = newFECEncoder(10, 3, 0)
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	p := s.rateLimiter.Load()
	burst := p.Burst()
	now := time.Now()
	tick := func(acked uint32, rtt int32) {
		now = now.Add(time.Second)
		s.kcp.snd_una += acked
		s.kcp.update_ack(rtt)
		s.kcp.update_ack(rtt + 100) // A slower queued sample must not inflate the target.
		s.adjustSend(now)
	}
	tick(1, 40)
	if s.kcp.snd_wnd != 32 {
		t.Fatal("a single small request grew the window")
	}
	for range 10 {
		tick(s.kcp.snd_wnd, 40)
	}
	// One paced RTT in flight, excluding parity and respecting the role ceiling.
	want := uint32((16 << 20) * 40 * 10 / (1000 * 1350 * 13))
	if s.kcp.snd_wnd != want || p.Burst() != burst {
		t.Fatalf("flight=%d want=%d, burst=%d want=%d", s.kcp.snd_wnd, want, p.Burst(), burst)
	}
	s.kcp.retransmits++
	tick(want, 40)
	if s.kcp.snd_wnd != want/2 || p.Limit() != 8<<20 {
		t.Fatal("loss did not reduce flight and pacing")
	}
	tick(want, 0)
	if s.kcp.snd_wnd != 32 {
		t.Fatal("short path retained excessive flight")
	}
}

func TestAdaptiveFlightRequiresBoundedPacing(t *testing.T) {
	for _, rateOn := range []bool{false, true} {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.SetWindowSize(128, 512)
		s.SetRateLimit(0)
		s.EnableAdaptiveSend(128<<10, 1350, true, rateOn)
		now := time.Now()
		for n := 1; n <= 5; n++ {
			s.kcp.snd_una += 200
			s.kcp.update_ack(1000)
			s.adjustSend(now.Add(time.Duration(n) * time.Second))
		}
		want := uint32(32)
		if rateOn {
			want = 128
		}
		if s.kcp.snd_wnd != want {
			t.Errorf("pacing=%t: flight=%d, want %d", rateOn, s.kcp.snd_wnd, want)
		}
	}
}

func TestAdaptiveFastPathRequiresSustainedACKs(t *testing.T) {
	s := &UDPSession{kcp: NewKCP(1, nil)}
	s.SetWindowSize(128, 512)
	w, initial := s.EnableAdaptiveSend(128<<10, 1350, true, true)
	p := s.rateLimiter.Load()
	burst := p.Burst()
	now := time.Now()
	tick := func(acks uint32, rtt int32) {
		now = now.Add(time.Second)
		s.kcp.snd_una += acks
		s.kcp.update_ack(rtt)
		s.adjustSend(now)
	}
	tick(1, 0)
	tick(2*w, 40)
	if p.Limit() != rate.Limit(initial) {
		t.Fatal("a small request or a long RTT raised the rate")
	}
	for range 5 {
		tick(256, 1)
	}
	if p.Limit() != rate.Limit(initial)*4 || p.Burst() != burst {
		t.Fatalf("unexpected fast path rate %v or burst %d", p.Limit(), p.Burst())
	}
	s.kcp.retransmits++
	tick(256, 1)
	if p.Limit() != rate.Limit(initial)*2 {
		t.Fatal("loss did not halve the elevated rate")
	}
	tick(0, 0)
	if p.Limit() != rate.Limit(initial)*2 {
		t.Fatal("an idle interval changed the rate")
	}
}
func TestAdaptiveTinySocketChargeAndManualOverride(t *testing.T) {
	for _, budget := range []int{1152, 2*mtuLimit - 1, 2 * mtuLimit, 4 << 10, 128 << 10} {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.EnableAdaptiveSend(budget, 1350, true, true)
		p := s.rateLimiter.Load()
		want := 64
		if budget < 2*mtuLimit {
			want = mtuLimit
			if p.Burst() != mtuLimit {
				t.Fatalf("burst %d for budget %d", p.Burst(), budget)
			}
		}
		if p.cost(64) != want || p.cost(2000) != 2000 {
			t.Errorf("wrong charge for budget %d", budget)
		}
		s.SetRateLimit(1024)
		if s.rateLimiter.Load().cost(64) != 64 {
			t.Fatal("manual rate inherited the automatic charge")
		}
	}
}

func TestAdaptiveProbeEligibilityAndCooldown(t *testing.T) {
	for _, budget := range []int{32 << 10, 64 << 10, 128 << 10, (1 << 20) - 1} {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.SetWindowSize(128, 512)
		w, base := s.EnableAdaptiveSend(budget, 1350, true, true)
		now := s.adaptive.next.Add(-time.Millisecond)
		tick := func(n uint32, dt time.Duration) {
			now = now.Add(dt)
			s.kcp.snd_una += n
			s.kcp.update_ack(1)
			s.adjustSend(now)
		}
		p := s.rateLimiter.Load()
		tick(2*w-1, 0)
		if p.Limit() != rate.Limit(base) {
			t.Fatal("probe started without two windows of ACKs")
		}
		tick(1, 0)
		if budget < 64<<10 {
			if p.Limit() != rate.Limit(base) {
				t.Fatal("small socket started probing")
			}
			continue
		}
		if p.Limit() != rate.Limit(base)*2 {
			t.Fatal("clean short path did not probe early")
		}
		tick(2*w, time.Millisecond)
		s.adaptive.queueDrop = true
		tick(2*w, 110*time.Millisecond)
		if p.Limit() != rate.Limit(base)*2 || s.kcp.snd_wnd != w/2 {
			t.Fatal("queue drop did not halve both limits")
		}
		tick(2*w, time.Millisecond)
		if p.Limit() != rate.Limit(base)*2 || s.kcp.snd_wnd != w/2 {
			t.Fatal("probe bypassed cooldown")
		}
		s.SetRateLimit(321)
		tick(4*w, time.Second)
		if s.rateLimiter.Load().Limit() != 321 {
			t.Fatal("probe replaced a manual rate")
		}
	}
}

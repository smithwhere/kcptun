package kcp

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestAdaptiveInitialTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
		s.SetNoDelay(1, 10, 2, 1)
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(128<<10, 1350, true, true)
		k.rx_srtt, k.rx_rto = 40, 50
		for range 32 {
			k.Send(make([]byte, 1300))
		}
		k.flush(flushEvent)
		// Two directions, 32 full 1,350-byte packets, 10+3 FEC at
		// 16 MiB/s take 6.69 ms in addition to the 50 ms RTT/ACK budget.
		first := k.snd_buf.at(0)
		if first.resendts-first.ts != 57 || first.rto != 50 {
			t.Fatalf("deadline=%d base=%d", first.resendts-first.ts, first.rto)
		}
		time.Sleep(50 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		if k.retransmits != 0 {
			t.Fatal("timed out before the paced ACK could arrive")
		}
		// An ACK-driven retry must still go out during the allowance.
		for _, sn := range []uint32{1, 2} {
			if !k.parse_ack(sn) {
				t.Fatalf("missing segment %d", sn)
			}
			k.parse_fastack(sn, first.ts)
		}
		k.flush(flushEvent)
		if k.ackRetries != 1 || first.xmit != 2 || first.resendts-first.ts != 50 {
			t.Fatal("fast retry was delayed or inherited the allowance")
		}
		k.parse_una(31)
		k.shrink_buf()
		time.Sleep(7 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		tail := k.snd_buf.at(0)
		if tail.xmit != 2 || tail.rto != 75 || tail.resendts-tail.ts != 75 {
			t.Fatal("genuine loss did not retry with the original backoff")
		}
	})
}

func TestAdaptiveInitialTimeoutLimits(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	s := &UDPSession{kcp: k}
	s.SetNoDelay(1, 10, 2, 1)
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	for _, tc := range []struct {
		rtt    int32
		rto    uint32
		flight int
		want   uint32
	}{
		{8, 30, 512, 30},     // short path
		{40, 50, 1, 50},      // lone packet
		{40, 50, 512, 90},    // one RTT
		{100, 110, 512, 160}, // hard cap
		{100, 200, 512, 200}, // existing variation already covers it
		{59970, 59980, 512, IKCP_RTO_MAX},
	} {
		k.rx_srtt, k.rx_rto = tc.rtt, tc.rto
		if got := k.initialRTO(tc.flight); got != tc.want {
			t.Errorf("rtt=%d flight=%d: got %d want %d", tc.rtt, tc.flight, got, tc.want)
		}
	}
	k.rx_srtt, k.rx_rto = 40, 50
	s.SetNoDelay(1, 100, 2, 1)
	if k.initialRTO(512) != 90 {
		t.Fatal("interval change bypassed the allowance cap")
	}
	s.SetNoDelay(1, 10, 2, 1)
	s.EnableAdaptiveSend(1<<20, 1350, true, true)
	if k.initialRTO(256) != 50 {
		t.Fatal("unlimited path gained a pacing delay")
	}
	for _, override := range []func(){func() { s.SetRateLimit(0) }, func() { s.SetWindowSize(37, 128) }} {
		s.EnableAdaptiveSend(128<<10, 1350, true, true)
		// The extended deadline crosses the 32-bit clock boundary.
		seg := segment{ts: ^uint32(20), rto: 50, xmit: 1}
		seg.resendts = seg.ts + k.initialRTO(32)
		k.snd_buf.Push(seg)
		k.scanValid = true
		override()
		got, _ := k.snd_buf.Pop()
		if got.resendts != got.ts+50 || k.scanValid || k.initialRTO(32) != 50 {
			t.Fatal("manual override retained automatic deadlines")
		}
	}
}

func TestAdaptiveSharedPacingCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var group PacingGroup
		p := group.peak(1000, 1000)
		start := time.Now()
		if !p.AllowN(start, 1000) {
			t.Fatal("empty initial bucket")
		}
		wait := func() (*UDPSession, <-chan bool) {
			s := &UDPSession{die: make(chan struct{})}
			done := make(chan bool, 1)
			go func() { done <- s.waitForSharedPacing(p, 1000) }()
			synctest.Wait()
			return s, done
		}
		first, head := wait()
		second, queued := wait()
		_, next := wait()
		if p.Tokens() != -1000 {
			t.Fatalf("expected just one outstanding batch, tokens=%v", p.Tokens())
		}
		close(second.die)
		if <-queued || !second.stopTx.Load() {
			t.Fatal("queued sender bypassed cancellation")
		}
		close(first.die)
		if <-head || !first.stopTx.Load() {
			t.Fatal("head waiter bypassed cancellation")
		}
		if !<-next || time.Since(start) != time.Second {
			t.Fatal("canceled senders consumed peer credit")
		}
	})
}

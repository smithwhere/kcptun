package kcp

import (
	"math"
	"testing"
	"time"
)

func TestAdaptiveLongWindow(t *testing.T) {
	for _, tc := range []struct {
		name              string
		window, pacing    bool
		peer, acked, want uint32
		rtt               int32
	}{
		{"full", true, true, 1024, 128, 256, 100},
		{"peer", true, true, 160, 128, 160, 100},
		{"partial", true, true, 1024, 127, 128, 100},
		{"fixed window", false, true, 1024, 128, 128, 100},
		{"fixed rate", true, false, 1024, 128, 128, 100},
		{"short path", true, true, 1024, 128, 128, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k}
			s.SetWindowSize(128, 512)
			s.EnableAdaptiveSend(1<<20, 1350, tc.window, tc.pacing)
			k.rmt_wnd = tc.peer
			k.snd_una += tc.acked
			k.update_ack(tc.rtt)
			s.adjustSend(s.adaptive.next)
			if k.snd_wnd != tc.want {
				t.Fatalf("window=%d want=%d", k.snd_wnd, tc.want)
			}
		})
	}

	k := NewKCP(1, nil)
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(1<<20, 1350, true, true)
	k.rmt_wnd = 4096
	for range 8 {
		k.snd_una += k.snd_wnd
		k.update_ack(100)
		s.adjustSend(s.adaptive.next)
	}
	want := uint32((1 << 20) / (2 * 1755))
	if k.snd_wnd != want {
		t.Fatalf("window %d, want %d", k.snd_wnd, want)
	}
	s.adaptive.queueDrop = true
	s.adjustSend(s.adaptive.next)
	if k.snd_wnd != want/2 {
		t.Fatal("loss did not reduce enlarged flight")
	}
}

func TestAdaptiveSendSkipsAcceptedSessions(t *testing.T) {
	for _, limit := range []uint32{0, 12345} {
		s := &UDPSession{kcp: NewKCP(1, nil), l: new(Listener)}
		s.SetWindowSize(1024, 512)
		s.SetRateLimit(limit)
		fixed := s.rateLimiter.Load()
		for _, opts := range []struct{ window, pacing bool }{
			{true, true}, {true, false}, {false, true},
		} {
			s.EnableAdaptiveSend(64<<10, 1350, opts.window, opts.pacing)
			s.SharePacing(new(PacingGroup))
			if s.adaptive != nil || s.kcp.timeouts.pacing != nil || s.kcp.ackBatch != 0 {
				t.Fatalf("accepted session enabled adaptive controls for %+v", opts)
			}
			if s.kcp.snd_wnd != 1024 || s.kcp.rcv_wnd != 512 || s.rateLimiter.Load() != fixed || s.kcp.manual.rate != limit {
				t.Fatalf("accepted session lost its fixed settings for %+v, rate=%d", opts, limit)
			}
		}
	}
}

func TestAdaptiveClientPoolPacing(t *testing.T) {
	var pool PacingGroup
	conn := func(group *PacingGroup, auto bool) *UDPSession {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(64<<10, 1350, auto, true)
		s.SharePacing(group)
		return s
	}
	a, b := conn(&pool, true), conn(&pool, true)
	p, q := a.rateLimiter.Load(), b.rateLimiter.Load()
	if p.shared == nil || p.shared != q.shared || p.Limiter == q.Limiter {
		t.Fatal("client pool budget or private feedback missing")
	}
	now := time.Now()
	if !p.shared.AllowN(now, p.Burst()) || q.shared.AllowN(now, 1) {
		t.Fatal("simultaneous bursts can spend the same credit twice")
	}
	if !q.Limiter.AllowN(now, q.Burst()) {
		t.Fatal("consumed sibling's session credit")
	}
	if conn(&pool, false).rateLimiter.Load().shared != nil || conn(nil, true).rateLimiter.Load().shared != nil {
		t.Fatal("manual or unshared session joined client pool")
	}
	if conn(new(PacingGroup), true).rateLimiter.Load().shared == p.shared {
		t.Fatal("two client pools share a budget")
	}
	b.SetWindowSize(37, 512)
	a.SetRateLimit(12345)
	if b.rateLimiter.Load().shared != nil || a.rateLimiter.Load().shared != nil {
		t.Fatal("manual override kept shared limiter")
	}
}

func TestManualPacedTailAfterACK(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	k.WndSize(128, 512)
	k.setManualPacing(manualPacing{rate: 10000, overhead: 28, data: 10, parity: 3})
	for range 10 {
		k.Send(make([]byte, 1000))
	}
	k.flush(flushEvent)
	now := currentMs()
	for seg := range k.snd_buf.ForEach {
		seg.ts = now - 210
		seg.resendts = now - 10
	}
	k.flush(IKCP_FLUSH_FULL)
	tail := k.snd_buf.at(9)
	if tail.resendts != tail.ts+2766 {
		t.Fatal("missing paced extension")
	}
	k.parse_una(9)
	k.shrink_buf()
	tail = k.snd_buf.at(0)
	if remaining := _itimediff(tail.resendts, now); remaining < 300 || remaining > 500 || k.scanValid {
		t.Fatalf("tail delay=%d, scanValid=%v", remaining, k.scanValid)
	}
	previous := tail.resendts
	k.parse_una(9)
	if tail.resendts != previous {
		t.Fatal("duplicate ACK moved the deadline")
	}
	tail.resendts = currentMs() - 1
	k.flush(IKCP_FLUSH_FULL)
	if tail.xmit != 2 {
		t.Fatal("lone tail failed to retransmit")
	}
}

func TestInterleavedRepairDeadline(t *testing.T) {
	start := uint32(math.MaxUint32 - 1)
	for elapsed, want := range []uint32{3, 2, 1, 0, 0} {
		if got := repairGrace(start+uint32(elapsed), start); got != want {
			t.Fatalf("after %d ms: %d", elapsed, got)
		}
	}
	packets := interleavedPackets(t)
	sent := 0
	k := NewKCP(1, func([]byte, int) { sent++ })
	k.rx_srtt = 40
	s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	for i, b := range packets[:9] {
		if i != 3 {
			s.kcpInput(b)
		}
	}
	if !k.repairPending {
		t.Fatal("did not arm interleaved gap timer")
	}
	k.repairStart = currentMs() - 4
	k.flush(IKCP_FLUSH_FULL)
	if sent != 1 || len(k.acklist) != 0 || k.repairPending {
		t.Fatal("expired repair budget held ACKs")
	}
}

func TestEarlyRetryWithoutFastResend(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 0, 0)
	k.cwnd, k.rmt_wnd = 32, 32
	k.WndSize(32, 32)
	for range 32 {
		k.Send([]byte{1})
	}
	k.flush(IKCP_FLUSH_FULL)
	k.parse_fastack(1, k.snd_buf.at(0).ts)
	k.flush(flushEvent)
	if k.ackRetries != 1 || k.ssthresh != 16 || k.cwnd != 16 {
		t.Fatalf("threshold %d, cwnd %d", k.ssthresh, k.cwnd)
	}
}

func TestFECShardMinWrap(t *testing.T) {
	d := newFECDecoder(10, 3)
	last := d.paws/13 - 1
	d.group(0)
	d.group(last)
	d.group(1)
	if got := DefaultSnmp.Copy().FECShardMin; got != uint64(last) {
		t.Fatalf("oldest group %d, expected %d", got, last)
	}
	d.group(6)
	if got := DefaultSnmp.Copy().FECShardMin; got != 6 {
		t.Fatalf("obsolete group %d", got)
	}
}

func TestAdaptivePacedLongWindow(t *testing.T) {
	for _, tc := range []struct {
		budget int
		rtt    int32
		want   uint32
	}{
		{64 << 10, 80, 128},
		{128 << 10, 40, 256},
		{128 << 10, 20, (16 << 20) * 20 / (1000 * 1755)},
	} {
		k := NewKCP(1, nil)
		s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(tc.budget, 1350, true, true)
		k.rmt_wnd = 512
		p := s.rateLimiter.Load()
		burst := p.Burst()
		for range 7 {
			k.snd_una += k.snd_wnd
			k.update_ack(tc.rtt)
			s.adjustSend(s.adaptive.next)
		}
		if k.snd_wnd != tc.want || p.Burst() != burst {
			t.Errorf("budget %d, RTT %d: window %d, want %d, burst %d", tc.budget, tc.rtt, k.snd_wnd, tc.want, p.Burst())
		}
	}
}

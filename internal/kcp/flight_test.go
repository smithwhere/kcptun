package kcp

import (
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestTimeoutFlightRetirement(t *testing.T) {
	// Selective ACKs can recycle segments, but only advancing UNA should
	// retire the original flight. Exercise sequence and timer wrap together.
	k := NewKCP(1, nil)
	k.snd_una = math.MaxUint32 - 48
	k.snd_nxt = k.snd_una
	add := func(n int) {
		for range n {
			k.snd_buf.Push(segment{sn: k.snd_nxt, xmit: 1})
			k.snd_nxt++
		}
	}
	add(96)
	end := k.snd_nxt
	a := &sendControl{dataShards: 10}
	k.timeouts.pacing = a
	start := uint32(math.MaxUint32 - 20)
	probe := func(at uint32) uint32 {
		return k.timeouts.delay(start+at, k.snd_buf.Len(), 40)
	}
	if probe(0) != 0 || probe(0) != 40 || probe(39) != 1 {
		t.Fatal("large flight should send just one probe before the ACK deadline")
	}
	for range 3 {
		if probe(40) != 0 {
			t.Fatal("blocked the first drain slot")
		}
	}
	if probe(40) != 1 {
		t.Fatal("released too many expired segments in the same slot")
	}
	add(95)
	if !k.parse_ack(end-1) || k.parse_una(end-1) != 95 {
		t.Fatal("failed to set up overlapping flights")
	}
	k.shrink_buf()
	if probe(40) != 1 {
		t.Fatal("a selective ACK renewed the probe allowance")
	}
	k.parse_una(end)
	k.shrink_buf()
	if k.timeouts.pacing != a || probe(41) != 0 || probe(41) != 40 {
		t.Fatal("the next window inherited the previous drain phase")
	}
	k.parse_una(k.snd_nxt - 1)
	k.shrink_buf()
	if probe(42) != 0 {
		t.Fatal("held a single segment behind a large flight")
	}
}

func TestTimeoutProbeBoundary(t *testing.T) {
	for _, tc := range []struct {
		flight int
		srtt   int32
		second uint32
	}{{79, 40, 0}, {80, 40, 40}, {80, 12, 0}, {80, 13, 13}, {80, 110, 48}} {
		b := timeoutBudget{pacing: &sendControl{dataShards: 10}}
		if b.delay(100, tc.flight, tc.srtt) != 0 || b.delay(100, tc.flight, tc.srtt) != tc.second {
			t.Fatalf("unexpected probe count for %+v", tc)
		}
	}
}

func TestGapDeadlineOnEvent(t *testing.T) {
	for _, event := range []FlushType{flushEvent, IKCP_FLUSH_ACKONLY} {
		synctest.Test(t, func(t *testing.T) {
			packets := fecPackets(t, 10, 3)
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3), fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(4<<20, 1350, true, true)
			k.rx_srtt = 40
			for range 80 {
				k.snd_buf.Push(segment{xmit: 1, resendts: currentMs() + 200})
			}
			s.kcpInput(packets[1])
			time.Sleep(2 * time.Millisecond)
			k.flush(event)
			if sent != 0 {
				t.Fatal("released an ACK before the repair deadline")
			}
			time.Sleep(time.Millisecond)
			k.flush(event)
			s.kcpInput(packets[2])
			k.flush(event)
			if sent != 2 || len(k.acklist) != 0 {
				t.Fatal("event relied on another timer or restarted the same gap")
			}
		})
	}
}

// The next paced batch can bring parity after 3 ms. An event in
// between should not cause a selective retry on the sending peer.
func TestPacedGapWaitsForTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct{ kb, flight int }{{64, 96}, {128, 96}, {4096, 79}} {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3), fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(tc.kb<<10, 1350, true, true)
			k.rx_srtt = 40
			for range tc.flight {
				k.snd_buf.Push(segment{xmit: 1, resendts: currentMs() + 200})
			}
			s.kcpInput(fecPackets(t, 10, 3)[1])
			time.Sleep(4 * time.Millisecond)
			k.flush(flushEvent)
			if sent != 0 {
				t.Fatalf("premature ACK on %+v", tc)
			}
			k.flush(IKCP_FLUSH_FULL)
			if sent != 1 {
				t.Fatal("timer did not release the ACK")
			}
		}
	})
}

func TestDenseIsolatedLossAndBurst(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3), chPostProcessing: make(chan sendRequest, 1)}
	s.SetNoDelay(1, 10, 2, 1)
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	k.rmt_wnd = 512
	k.rx_srtt = 40
	for range 96 {
		k.Send([]byte{1})
	}
	k.flush(flushEvent)
	check := func(pair bool) {
		t.Helper()
		if err := s.enqueuePostProcessing(sendRequest{}); err != nil {
			t.Fatal(err)
		}
		if got := (<-s.chPostProcessing).interleave; got != pair {
			t.Fatalf("interleave=%t want %t", got, pair)
		}
	}
	p := fecPackets(t, 10, 3)
	for _, i := range []int{1, 0, 3, 2} {
		s.kcpInput(p[i])
	}
	check(true)
	s.kcpInput(p[5])
	check(false)
	s.kcpInput(p[4])
	k.flush(IKCP_FLUSH_FULL)
	for i := uint32(6); i < 10; i++ {
		k.ack_push(i, 1)
		k.flush(flushEvent)
		if len(k.acklist) != int((i-5)%4) {
			t.Fatalf("pending ACKs after %d: %d", i, len(k.acklist))
		}
	}
	s.adaptive.noteRetry(8)
	s.adaptive.noteRetry(9)
	check(true)
	s.adaptive.retryRun = 0
	check(false)
	s.adaptive.noteGap(5)
	check(true)
}

func TestBusyFECWindowOnInput(t *testing.T) {
	for _, tc := range []struct {
		name         string
		remaining    int
		credit, want uint32
	}{
		{"saturated", 96, 512, 384}, {"partial flight", 95, 512, 256},
		{"credit", 96, 300, 300}, {"queueing", 96, 512, 256},
		{"manual", 96, 512, 128}, {"immediate", 96, 512, 128}, {"no progress", 96, 512, 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, func([]byte, int) {})
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3)}
			s.SetWindowSize(128, 512)
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(4<<20, 1350, true, true)
			k.minRTT, k.rx_srtt = 40, 40
			k.snd_una = 127
			k.snd_nxt = 128 + uint32(tc.remaining)
			for sn := k.snd_una; sn != k.snd_nxt; sn++ {
				k.snd_buf.Push(segment{sn: sn, xmit: 1, resendts: currentMs() + 200})
			}
			switch tc.name {
			case "manual":
				s.SetRateLimit(0)
			case "immediate":
				s.SetACKNoDelay(true)
			case "queueing":
				k.rx_srtt = 49
			case "no progress":
				s.adaptive.una = 1
			}
			b := make([]byte, fecHeaderSizePlus2+IKCP_OVERHEAD)
			seg := segment{conv: 1, cmd: IKCP_CMD_WINS, wnd: uint16(tc.credit), una: 128}
			seg.encode(b[fecHeaderSizePlus2:])
			newFECEncoder(10, 3, 0).encode(b, math.MaxUint32)
			s.kcpInput(b)
			if k.snd_wnd != tc.want {
				t.Fatalf("window %d, want %d", k.snd_wnd, tc.want)
			}
		})
	}
}

func TestPacedBurstAfterLateWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, kb := range []int{64, 128, 256} {
			s := &UDPSession{kcp: NewKCP(1, nil), fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.EnableAdaptiveSend(kb<<10, 1350, true, true)
			s.SharePacing(new(PacingGroup))
			p := s.rateLimiter.Load()
			full := p.Burst()
			now := time.Now()
			p.trimBurst(now, full/2-1)
			if int(p.TokensAt(now)) != full {
				t.Fatal("small write lost credit")
			}
			p.trimBurst(now, 3*full/4)
			wantPartial := map[int]int{64: full / 2, 128: 3 * full / 4, 256: full}[kb]
			if int(p.TokensAt(now)) != wantPartial || int(p.shared.TokensAt(now)) != full {
				t.Fatalf("%d KiB: partial batch credit %v, want %d", kb, p.TokensAt(now), wantPartial)
			}
			time.Sleep(20 * time.Millisecond)
			now = time.Now()
			if !p.AllowN(now, full) {
				t.Fatal("failed to spend initial credit")
			}
			time.Sleep(20 * time.Millisecond)
			now = time.Now()
			p.trimBurst(now, full)
			want := full / 2
			if kb == 256 {
				want = full
			}
			if int(p.TokensAt(now)) != want || int(p.shared.TokensAt(now)) != full {
				t.Fatalf("%d KiB: local %v shared %v want %d/%d", kb, p.TokensAt(now), p.shared.TokensAt(now), want, full)
			}
		}
	})
}

package kcp

import (
	"testing"
	"testing/synctest"
	"time"
)

// A whole batch of cumulative ACKs can arrive just after the old half-RTT
// probe delay. Releasing the batch of retries then would duplicate data
// even while the ACKs are already advancing the window.
func TestPlainDelayedACKTrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		s := &UDPSession{kcp: k}
		s.SetNoDelay(1, 10, 2, 1)
		s.SetWindowSize(256, 512)
		s.EnableAdaptiveSend(4<<20, 1350, true, true)
		k.rmt_wnd, k.rx_srtt, k.rx_rto = 512, 26, 36
		for range 256 {
			k.Send([]byte{1})
		}
		k.flush(IKCP_FLUSH_FULL)
		start := k.snd_buf.at(0).ts
		time.Sleep(49 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		if k.retransmits != 1 {
			t.Fatalf("first timeout sent %d probes", k.retransmits)
		}
		time.Sleep(13 * time.Millisecond)
		for una := uint32(8); una <= 256; una += 8 {
			var ack [IKCP_OVERHEAD]byte
			seg := segment{conv: 1, cmd: IKCP_CMD_ACK, wnd: 512, ts: start, sn: una - 1, una: una}
			seg.encode(ack[:])
			if k.Input(ack[:], IKCP_PACKET_REGULAR, false) != 0 {
				t.Fatal("invalid ACK")
			}
			time.Sleep(time.Millisecond)
		}
		if k.retransmits != 2 || k.WaitSnd() != 0 || k.timeouts.used != 0 {
			t.Fatalf("retries=%d pending=%d budget=%d", k.retransmits, k.WaitSnd(), k.timeouts.used)
		}
	})
}

func TestPlainProbeDeadline(t *testing.T) {
	// A missing probe or ACK must not keep moving the drain deadline.
	// Cross the clock wrap and the ordinary 30 ms budget reset.
	b := timeoutBudget{pacing: &sendControl{unlimited: true}}
	start := ^uint32(5)
	retry := func(ms uint32) uint32 { return b.delay(start+ms, 128, 90) }
	if retry(0) != 0 || retry(1) != 31 || retry(32) != 0 || retry(63) != 1 {
		t.Fatal("wrong staggered probe schedule")
	}
	for range 4 {
		if retry(64) != 0 {
			t.Fatal("stalled a genuinely lost flight")
		}
	}
	if retry(64) != 16 {
		t.Fatal("expected a full slot after the first retry batch")
	}
}

func TestPlainProbeDuringLoss(t *testing.T) {
	for _, a := range []*sendControl{
		{unlimited: true, hadLoss: true, baseRate: 1 << 24, speed: 1 << 24},
		{unlimited: true, baseRate: 1 << 24, speed: 1 << 23},
	} {
		b := timeoutBudget{pacing: a}
		retry := func(ms uint32) uint32 { return b.delay(ms, 128, 30) }
		if retry(0) != 0 || retry(0) != 0 || retry(1) != 14 {
			t.Fatal("staggered probes during loss or rate recovery")
		}
		for range 8 {
			if retry(15) != 0 {
				t.Fatal("slowed the normal retry batch during loss")
			}
		}
		if retry(15) != 1 {
			t.Fatal("exceeded the normal retry batch")
		}
	}
}

// Only cumulative ACKs can postpone a batch. Even repeated progress
// cannot defer a retry beyond the original flight's absolute bound.
func TestPlainProbeProgressBound(t *testing.T) {
	k := NewKCP(1, nil)
	for sn := range uint32(128) {
		k.snd_buf.Push(segment{sn: sn, xmit: 1})
	}
	k.snd_nxt = 128
	b := &k.timeouts
	b.pacing = &sendControl{unlimited: true}
	start := ^uint32(110)
	retry := func(ms uint32) uint32 { return b.delay(start+ms, k.snd_buf.Len(), 30) }
	if retry(0) != 0 || retry(30) != 0 {
		t.Fatal("missing probes")
	}
	k.parse_una(8)
	k.shrink_buf()
	if retry(60) != 16 {
		t.Fatal("did not wait for the next cumulative ACK")
	}
	k.parse_una(8)
	if !k.parse_ack(17) || retry(65) != 11 {
		t.Fatal("a duplicate or selective ACK restarted the delay")
	}
	for ms := uint32(70); ms < 252; ms += 10 {
		k.parse_una(k.snd_una + 1)
		k.shrink_buf()
		if got := retry(ms); got != min(16, 252-ms) {
			t.Fatalf("delay at %d was %d", ms, got)
		}
	}
	if retry(252) != 0 || retry(253) != 0 {
		t.Fatal("ACKs prevented the bounded retry drain")
	}
}

func TestPlainProbeNoACK(t *testing.T) {
	b := timeoutBudget{pacing: &sendControl{unlimited: true}}
	sent := 0
	for ms := range uint32(288) {
		for b.delay(ms, 128, 64) == 0 {
			sent++
			if sent > 200 {
				t.Fatal("unbounded retry batch")
			}
		}
		if ms == 63 && sent != 2 || ms == 255 && sent != 50 {
			t.Fatalf("after %d ms sent %d retries", ms, sent)
		}
	}
	if sent < 128 {
		t.Fatal("did not drain a lost window")
	}
}

func TestPlainProbeAfterInteractiveTimeout(t *testing.T) {
	k := NewKCP(1, nil)
	s := &UDPSession{kcp: k}
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	a := s.adaptive
	k.rmt_wnd, k.minRTT, k.rx_srtt = 512, 30, 31
	k.snd_una, k.retransmits = 2, 1
	s.adjustSend(a.next)
	if !a.hadLoss || !a.plainHold || k.snd_wnd != 128 {
		t.Fatal("expected cooldown after a single interactive timeout")
	}
	b := timeoutBudget{pacing: a}
	if b.delay(1, 128, 31) != 0 || b.delay(2, 128, 31) != 30 {
		t.Fatal("a single late ACK released the next window")
	}
	k.snd_una, k.minRTT, k.retransmits = 4, 30, 2
	s.adjustSend(a.next)
	if a.plainHold || k.snd_wnd != 64 {
		t.Fatal("repeated loss must trigger normal backoff")
	}
}

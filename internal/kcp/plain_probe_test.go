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
	if retry(64) != 1 {
		t.Fatal("released an oversized retry batch")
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

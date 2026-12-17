package kcp

import (
	"testing"
	"time"
)

// The ACK for the last interactive write can arrive on the same tick
// as its timeout. Start a full transfer before the next feedback sample.
func TestPacedStartupAfterIsolatedRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		budget   int
		ackRetry bool
	}{
		{"64KiB/timeout", 64 << 10, false},
		{"128KiB/timeout", 128 << 10, false},
		{"128KiB/selective", 128 << 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &UDPSession{kcp: NewKCP(1, nil), fecEncoder: newFECEncoder(10, 3, 0)}
			k := s.kcp
			s.SetWindowSize(128, 512)
			base, _ := s.EnableAdaptiveSend(tc.budget, 1350, true, true)
			a := s.adaptive
			a.next = time.Now().Add(time.Minute)
			limit, burst := a.pacer.Limit(), a.pacer.Burst()
			k.minRTT, k.rx_srtt, k.fecAckLimit = 31, 31, 10
			k.rmt_wnd, k.snd_una, k.retransmits = 512, 16, 1
			if tc.ackRetry {
				k.ackRetries = 1
			}
			for range base {
				k.snd_buf.Push(segment{xmit: 1})
			}
			s.probeAfterACK(15)
			if k.snd_wnd != 4*base || a.pacer.Limit() != limit || a.pacer.Burst() != burst {
				t.Fatalf("got window=%d rate=%v burst=%d", k.snd_wnd, a.pacer.Limit(), a.pacer.Burst())
			}
		})
	}
}

func TestPacedStartupPressure(t *testing.T) {
	for _, tc := range []string{"repeated", "queue", "cooldown", "rtt", "credit", "quiet", "manual", "no FEC ACKs", "partial", "large group"} {
		t.Run(tc, func(t *testing.T) {
			s := &UDPSession{kcp: NewKCP(1, nil), fecEncoder: newFECEncoder(10, 3, 0)}
			k := s.kcp
			if tc == "large group" {
				s.fecEncoder = newFECEncoder(20, 3, 0)
			}
			s.SetWindowSize(128, 512)
			w, _ := s.EnableAdaptiveSend(128<<10, 1350, true, true)
			a := s.adaptive
			k.minRTT, k.rx_srtt, k.fecAckLimit = 30, 31, 10
			k.rmt_wnd, k.snd_una, k.retransmits = 512, 16, 1
			flight := int(w)
			switch tc {
			case "repeated":
				k.retransmits = 2
			case "queue":
				a.queueDrop = true
			case "cooldown":
				a.hadLoss = true
			case "rtt":
				k.rx_srtt = 38
			case "credit":
				k.rmt_wnd = w
			case "quiet":
				flight = 8
			case "manual":
				s.SetRateLimit(0)
			case "no FEC ACKs":
				k.fecAckLimit = 0
			case "partial":
				k.snd_una--
			}
			for range flight {
				k.snd_buf.Push(segment{xmit: 1})
			}
			if a.startupProbe(k, k.snd_una) {
				t.Fatal("unexpected startup probe")
			}
			s.probeAfterACK(k.snd_una - 1)
			if k.snd_wnd != w {
				t.Fatalf("changed window to %d", k.snd_wnd)
			}
			if (tc == "queue" || tc == "repeated" || tc == "rtt") && s.feedback(k.snd_una) != sendBackoff {
				t.Fatal("ignored pressure")
			}
		})
	}
}

func TestPacedBusyTimeoutAfterStartup(t *testing.T) {
	k := NewKCP(1, nil)
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	k.minRTT, k.rx_srtt, k.fecAckLimit = 30, 31, 10
	k.rmt_wnd, k.snd_wnd, k.retransmits = 512, 64, 1
	for range 64 {
		k.snd_buf.Push(segment{xmit: 1})
	}
	if s.feedback(64) != sendHold || s.feedback(63) != sendBackoff {
		t.Fatal("one timeout requires a full window to hold")
	}
	k.retransmits++
	if s.feedback(64) != sendBackoff {
		t.Fatal("repeated timeouts did not trigger backoff")
	}
}

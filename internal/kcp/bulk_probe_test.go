package kcp

import (
	"testing"
	"time"
)

func TestBulkWriteAfterShortMessages(t *testing.T) {
	for _, tc := range []struct {
		name string
		want uint32
	}{
		{"warm", 128}, {"peer cap", 48}, {"role cap", 96}, {"paced RTT", 95},
		{"too little data", 16}, {"cold", 16}, {"stale", 16}, {"inflated RTT", 16},
		{"retry", 16}, {"drop", 16}, {"backoff", 16}, {"busy peer", 16},
		{"manual window", 16}, {"manual rate", 16}, {"zero rate", 16},
		{"immediate ACK", 16}, {"plain", 16}, {"128 KiB", 32}, {"tiny socket", 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, func([]byte, int) {})
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetNoDelay(1, 10, 2, 1)
			budget := 64 << 10
			role := 128
			switch tc.name {
			case "128 KiB":
				budget *= 2
			case "tiny socket":
				budget /= 2
			case "role cap":
				role = 96
			case "plain":
				s.fecEncoder = nil
			}
			s.SetWindowSize(role, 512)
			w, _ := s.EnableAdaptiveSend(budget, 1350, true, true)
			k.minRTT, k.rx_srtt, k.fecAckLimit = 31, 32, 10
			k.snd_una, k.snd_nxt, k.rmt_wnd = 21, 21, 512
			a := s.adaptive
			count := int(w)
			switch tc.name {
			case "peer cap":
				k.rmt_wnd = 48
			case "busy peer":
				k.rmt_wnd = 0
			case "cold":
				k.snd_una, k.snd_nxt = 15, 15
			case "paced RTT":
				k.minRTT, k.rx_srtt = 20, 21
			case "too little data":
				count--
			case "stale":
				k.minRTT = -1
			case "inflated RTT":
				k.rx_srtt = 39
			case "retry":
				k.retransmits++
			case "drop":
				a.queueDrop = true
			case "backoff":
				a.hadLoss = true
			case "manual window":
				s.SetWindowSize(16, 512)
			case "manual rate":
				s.SetRateLimit(1 << 20)
			case "zero rate":
				s.SetRateLimit(0)
			case "immediate ACK":
				s.SetACKNoDelay(true)
			}
			p := s.rateLimiter.Load()
			burst, limit := p.Burst(), p.Limit()
			for range count {
				k.Send([]byte{1})
			}
			a.probeBulkWrite(k)
			if k.snd_wnd != tc.want || p.Limit() != limit || p.Burst() != burst {
				t.Fatalf("window %d, want %d, rate %v burst %d", k.snd_wnd, tc.want, p.Limit(), p.Burst())
			}
		})
	}
}

func TestBulkProbeExpires(t *testing.T) {
	for _, tc := range []string{"idle", "hold", "backoff", "window override", "rate override", "partial", "short flight", "cooldown", "capped", "retry"} {
		t.Run(tc, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.SetNoDelay(1, 10, 2, 1)
			_, base := s.EnableAdaptiveSend(64<<10, 1350, true, true)
			a := s.adaptive
			k.snd_wnd, k.rmt_wnd, k.snd_una = 128, 512, 128
			k.minRTT, k.rx_srtt, k.fecAckLimit = 32, 33, 10
			n := 96
			switch tc {
			case "partial":
				k.snd_una--
			case "short flight":
				n--
			case "cooldown":
				a.hadLoss = true
			case "capped":
				k.rmt_wnd = 128
			case "retry":
				k.retransmits, k.ackRetries = 1, 1
			}
			for range n {
				k.snd_buf.Push(segment{xmit: 1})
			}
			p := s.rateLimiter.Load()
			burst := p.Burst()
			s.adjustSend(a.next)
			switch tc {
			case "partial", "short flight", "cooldown", "capped", "retry":
				if a.bulkProbe || p.Limit() > 1<<23 {
					t.Fatal("unsafe rate probe")
				}
				return
			}
			if !a.bulkProbe || p.Limit() != 16<<20 || p.Burst() != burst || a.pacedFlight(32) != 152 {
				t.Fatalf("probe changed flight or burst limits: rate=%v burst=%d", p.Limit(), p.Burst())
			}
			switch tc {
			case "window override":
				s.SetWindowSize(77, 512)
			case "rate override":
				s.SetRateLimit(512 << 10)
			default:
				if tc == "hold" {
					k.retransmits, k.ackRetries = 1, 1
					k.snd_una += 64
				}
				if tc == "backoff" {
					a.queueDrop = true
				}
				s.adjustSend(a.next.Add(time.Millisecond))
			}
			if a.bulkProbe || a.speed != base || uint32(p.Limit()) != base {
				t.Fatal("probe survived feedback or override")
			}
			if tc == "rate override" && s.rateLimiter.Load().Limit() != 512<<10 {
				t.Fatal("overrode fixed rate")
			}
			if tc == "window override" && k.snd_wnd != 77 {
				t.Fatal("overrode fixed window")
			}
		})
	}
}

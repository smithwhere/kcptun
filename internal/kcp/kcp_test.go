package kcp

import (
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestAdaptiveFECCohortTimeout(t *testing.T) {
	// A delayed return batch can cross the normal timeout budget reset.
	// Only the first two retries should be sent before their ACKs can return.
	start := uint32(math.MaxUint32 - 12)
	for _, tc := range []struct {
		n    int
		rtt  int32
		wait uint32
	}{
		{39, 40, 10}, {40, 40, 40}, {48, 110, 48}, {128, 8, 2},
	} {
		b := timeoutBudget{pacing: &sendControl{dataShards: 10}}
		if b.delay(start, tc.n, tc.rtt) != 0 || b.delay(start, tc.n, tc.rtt) != 0 {
			t.Fatal("deferred a probe")
		}
		for elapsed := uint32(0); elapsed < tc.wait; elapsed++ {
			if got := b.delay(start+elapsed, tc.n, tc.rtt); got != tc.wait-elapsed {
				t.Fatalf("flight %d RTT %d after %d ms: wait %d, want %d", tc.n, tc.rtt, elapsed, got, tc.wait-elapsed)
			}
		}
		if b.delay(start+tc.wait, tc.n, tc.rtt) != 0 {
			t.Fatal("extended deadline")
		}
	}
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
		s.SetWindowSize(128, 512)
		k.rmt_wnd = 512
		s.SetNoDelay(1, 10, 2, 1)
		s.EnableAdaptiveSend(4<<20, 1350, true, true)
		k.rx_srtt, k.rx_rto = 40, 50
		for range 64 {
			k.Send([]byte{1})
		}
		k.flush(flushEvent)
		time.Sleep(60 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		if k.retransmits != 2 {
			t.Fatalf("probes %d", k.retransmits)
		}
		time.Sleep(15 * time.Millisecond)
		k.snd_buf.at(4).fastack = 2
		k.Send([]byte{1})
		k.flush(flushEvent)
		if k.retransmits != 3 || k.ackRetries != 1 || k.snd_buf.at(64).xmit != 1 {
			t.Fatal("blocked new data, delayed a selective retry or replayed the batch")
		}
		k.parse_una(63)
		k.shrink_buf()
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_buf.at(0).xmit != 2 || k.retransmits != 4 {
			t.Fatal("held a short tail after cumulative ACK")
		}
	})
}

func TestAdaptiveIsolatedGapDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		packets := fecPackets(t, 10, 3)
		sent := 0
		k := NewKCP(1, func([]byte, int) { sent++ })
		s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
		s.SetNoDelay(1, 10, 2, 1)
		s.EnableAdaptiveSend(4<<20, 1350, true, true)
		k.rx_srtt = 40
		s.kcpInput(packets[1])
		if next := k.flush(IKCP_FLUSH_FULL); next != 3 || sent != 0 {
			t.Fatalf("early gap ACK: sent %d next %d", sent, next)
		}
		time.Sleep(3 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		s.kcpInput(packets[2])
		k.flush(IKCP_FLUSH_FULL)
		if k.repairPending || sent != 2 {
			t.Fatal("another packet restarted the expired gap timer")
		}
		s.kcpInput(packets[0])
		s.kcpInput(packets[4])
		if !k.repairPending {
			t.Fatal("a different gap lost its repair opportunity")
		}
	})
}

func TestAdaptiveWindowHeadroom(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		kb                   int
		window, acks, credit uint32
		flight               int
		rtt, srtt            int32
		want                 uint32
	}{
		{"small startup", 128, 32, 32, 1024, 16, 40, 41, 128},
		{"paced saturated", 128, 128, 128, 1024, 96, 40, 45, 382},
		{"paced credit", 128, 128, 128, 300, 96, 40, 41, 300},
		{"paced partial flight", 128, 128, 128, 1024, 95, 40, 41, 256},
		{"paced partial progress", 128, 128, 127, 1024, 96, 40, 41, 128},
		{"paced rising RTT", 128, 128, 128, 1024, 96, 40, 46, 256},
		{"paced single group", 128, 128, 128, 1024, 96, 40, 41, 256},
		{"paced retry", 128, 128, 128, 1024, 96, 40, 41, 256},
		{"paced immediate", 128, 128, 128, 1024, 96, 40, 41, 256},
		{"partial", 128, 32, 31, 1024, 16, 40, 41, 64},
		{"client credit", 128, 32, 32, 77, 16, 40, 41, 77},
		{"small busy", 64, 128, 128, 1024, 64, 40, 41, 191},
		{"small idle", 64, 128, 128, 1024, 63, 40, 41, 128},
		{"small queueing", 64, 128, 128, 1024, 70, 40, 51, 128},
		{"small cap", 64, 128, 128, 1024, 80, 110, 112, 256},
		{"long path", 4096, 128, 128, 1024, 64, 110, 112, 384},
		{"long partial", 4096, 128, 127, 1024, 64, 110, 112, 128},
		{"long peer credit", 4096, 128, 128, 300, 65, 110, 112, 300},
		{"long queueing", 4096, 128, 128, 1024, 65, 110, 124, 256},
		{"long sparse retry", 4096, 128, 128, 1024, 65, 110, 110, 256},
		{"long ordinary", 4096, 128, 128, 1024, 65, 80, 80, 256},
		{"long immediate", 4096, 128, 128, 1024, 65, 110, 112, 256},
		{"long drop", 4096, 128, 128, 1024, 65, 110, 112, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.SetNoDelay(1, 10, 2, 1)
			k.snd_una = math.MaxUint32 - 10
			s.EnableAdaptiveSend(tc.kb<<10, 1350, true, true)
			k.snd_wnd, k.rmt_wnd = tc.window, tc.credit
			k.snd_una += tc.acks
			k.minRTT, k.rx_srtt = tc.rtt, tc.srtt
			k.fecAckLimit, k.fecGap = 20, 6
			for range tc.flight {
				k.snd_buf.Push(segment{})
			}
			switch tc.name {
			case "long drop":
				s.adaptive.queueDrop = true
			case "paced single group":
				k.fecGap = 1
			case "long sparse retry", "paced retry":
				k.ackRetries, k.retransmits = 1, 1
			case "long immediate", "paced immediate":
				s.SetACKNoDelay(true)
			}
			p := s.rateLimiter.Load()
			burst, limit := p.Burst(), p.Limit()
			s.adjustSend(s.adaptive.next)
			if k.snd_wnd != tc.want || p.Burst() != burst || p.Limit() > limit {
				t.Fatalf("window %d want %d, burst %d, rate %v", k.snd_wnd, tc.want, p.Burst(), p.Limit())
			}
		})
	}
}

func TestOpeningTimeoutFeedback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
		s.SetWindowSize(128, 512)
		s.SetNoDelay(1, 10, 2, 1)
		window, _ := s.EnableAdaptiveSend(4<<20, 1350, true, true)
		a := s.adaptive
		k.Send([]byte("open"))
		k.Send([]byte("tag"))
		k.flush(flushEvent)
		for i := range 4 {
			head := k.snd_buf.at(0)
			old := head.rto
			time.Sleep(time.Duration(old) * time.Millisecond)
			k.flush(IKCP_FLUSH_FULL)
			s.adjustSend(time.Now())
			if head.rto <= old || k.retransmits != uint64(2*(i+1)) || k.ackRetries != 0 {
				t.Fatal("opening losses must still be counted and backed off")
			}
			if k.snd_wnd != window || a.speed != a.baseRate || !a.hadLoss {
				t.Fatal("opening timeouts changed limits or permitted a probe")
			}
		}
		k.update_ack(40)
		time.Sleep(time.Duration(k.snd_buf.at(0).rto) * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		s.adjustSend(time.Now())
		if k.snd_wnd != window/2 || a.speed != a.baseRate/2 {
			t.Fatal("did not resume normal backoff after an RTT sample")
		}
	})
}

func TestOpeningTimeoutBounds(t *testing.T) {
	for _, name := range []string{"four", "five", "reply", "progress", "drop", "blocked", "queued", "selective", "small", "manual", "no FEC"} {
		t.Run(name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			budget := 1 << 20
			if name == "small" {
				budget--
			}
			if name == "no FEC" {
				s.fecEncoder = nil
			}
			s.EnableAdaptiveSend(budget, 1350, true, true)
			k.snd_nxt, k.retransmits = 4, 1
			switch name {
			case "five":
				k.snd_nxt++
			case "reply":
				k.rcv_nxt++
			case "progress":
				k.snd_una++
			case "drop":
				s.adaptive.queueDrop = true
			case "blocked":
				k.rmt_wnd = 0
			case "queued":
				k.Send([]byte{1})
			case "selective":
				k.ackRetries++
			case "manual":
				s.SetRateLimit(0)
			}
			want := sendBackoff
			if name == "four" {
				want = sendHold
			}
			if got := s.feedback(k.snd_una); got != want {
				t.Fatalf("feedback %d, want %d", got, want)
			}
		})
	}
}

func TestSpacedFECACKClock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		flight int
		prompt bool
	}{
		{"lower", 20, true}, {"upper", 79, true}, {"short", 19, false}, {"dense", 80, false},
		{"few gaps", 40, false}, {"burst", 40, false}, {"cut", 40, false}, {"drop", 40, false},
		{"low RTT", 40, false}, {"manual", 40, false}, {"small", 40, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3)}
			s.SetNoDelay(1, 10, 2, 1)
			budget := 4 << 20
			if tc.name == "small" {
				budget = 128 << 10
			}
			s.EnableAdaptiveSend(budget, 1350, true, true)
			k.rx_srtt = 40
			for range tc.flight {
				k.snd_buf.Push(segment{sn: k.snd_nxt, xmit: 1, resendts: currentMs() + 200})
				k.snd_nxt++
			}
			a := s.adaptive
			for range 3 {
				a.noteGap(1)
			}
			switch tc.name {
			case "few gaps":
				a.singleGaps = 2
			case "burst":
				a.noteGap(4)
			case "cut":
				a.speed /= 2
			case "drop":
				a.queueDrop = true
			case "low RTT":
				k.rx_srtt = 8
			case "manual":
				s.SetRateLimit(0)
			}
			p := fecPackets(t, 10, 3)
			s.kcpInput(p[0])
			if sent != 0 {
				t.Fatal("flushed a single ACK")
			}
			s.kcpInput(p[1])
			if (sent == 1) != tc.prompt || (len(k.acklist) == 0) != tc.prompt {
				t.Fatalf("sent %d packets with %d pending ACKs", sent, len(k.acklist))
			}
		})
	}
}

func TestSpacedFECRepair(t *testing.T) {
	for _, repair := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3)}
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(4<<20, 1350, true, true)
			k.rx_srtt = 40
			for range 40 {
				k.snd_buf.Push(segment{sn: k.snd_nxt, xmit: 1, resendts: currentMs() + 200})
				k.snd_nxt++
			}
			s.adaptive.noteGap(1)
			s.adaptive.noteGap(1)
			p := fecPackets(t, 10, 3)
			s.kcpInput(p[1])
			time.Sleep(4 * time.Millisecond)
			s.kcpInput(p[2])
			if next := k.flush(IKCP_FLUSH_FULL); next != 6 || sent != 0 {
				t.Fatalf("released a repairable gap too early: next=%d sent=%d", next, sent)
			}
			if repair {
				for _, packet := range p[3:11] {
					s.kcpInput(packet)
				}
				if k.rcv_nxt != 10 {
					t.Fatal("failed to repair first segment")
				}
			} else {
				time.Sleep(6 * time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
			}
			if sent != 1 || k.repairPending || len(k.acklist) != 0 {
				t.Fatalf("repair=%v did not release pending ACKs on time", repair)
			}
		})
	}
}

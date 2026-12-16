package kcp

import (
	"math"
	"testing"

	"golang.org/x/time/rate"
)

func TestAdaptiveFECRetryFeedback(t *testing.T) {
	const (
		grow = 256
		hold = 128
		cut  = 64
	)
	for _, tc := range []struct {
		name              string
		acked             uint32
		retries, timeouts uint64
		srtt              int32
		want              uint32
	}{
		{"sparse", 128, 4, 2, 50, grow},
		{"more timeouts", 128, 4, 3, 41, hold},
		{"partial window", 127, 2, 1, 41, hold},
		{"two codewords", 20, 2, 1, 41, hold},
		{"too little evidence", 19, 2, 1, 41, cut},
		{"moderate", 128, 16, 8, 41, hold},
		{"retry storm", 128, 17, 0, 41, cut},
		{"timeout storm", 128, 16, 9, 41, cut},
		{"inflated RTT", 128, 4, 2, 51, cut},
		{"stalled", 0, 1, 0, 40, cut},
		{"queue drop", 128, 1, 0, 40, cut},
		{"short RTT", 128, 1, 1, 8, cut},
		{"zero credit", 128, 1, 1, 40, cut},
		{"no RTT", 128, 1, 1, 40, cut},
		{"no FEC", 128, 1, 1, 40, cut},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			k.rmt_wnd = 512
			k.snd_una = math.MaxUint32 - 10
			k.retransmits, k.ackRetries = 30, 12
			if tc.name == "no FEC" {
				s.fecEncoder = nil
			}
			s.EnableAdaptiveSend(4<<20, 1350, true, true)
			k.minRTT, k.rx_srtt = 40, tc.srtt
			switch tc.name {
			case "short RTT":
				k.minRTT = 8
			case "zero credit":
				k.rmt_wnd = 0
			case "no RTT":
				k.minRTT = -1
			case "queue drop":
				s.adaptive.queueDrop = true
			}
			k.snd_una += tc.acked
			k.retransmits += tc.retries
			k.ackRetries += tc.retries - tc.timeouts
			s.adjustSend(s.adaptive.next)
			limit := rate.Inf
			if tc.want == cut {
				limit = 256 << 20
			}
			if k.snd_wnd != tc.want || s.rateLimiter.Load().Limit() != limit {
				t.Fatalf("window=%d rate=%v, want %d/%v", k.snd_wnd, s.rateLimiter.Load().Limit(), tc.want, limit)
			}
		})
	}
}

func TestAdaptiveFECModerateLossAndStall(t *testing.T) {
	k := NewKCP(1, nil)
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	k.rmt_wnd = 512
	for range 10 {
		k.snd_una += 100
		k.minRTT, k.rx_srtt = 40, 43
		k.retransmits += 6
		k.ackRetries += 4
		s.adjustSend(s.adaptive.next)
		if k.snd_wnd != 128 || s.adaptive.limit() != rate.Inf {
			t.Fatal("moderate retries collapsed the active flight")
		}
	}
	k.retransmits++
	s.adjustSend(s.adaptive.next)
	if k.snd_wnd != 64 || s.adaptive.limit() != 256<<20 {
		t.Fatal("stalled ACKs failed to cut limits")
	}
}

func TestAdaptiveFECRespectsSocketControls(t *testing.T) {
	for _, mode := range []string{"small", "fixed rate", "fixed window"} {
		t.Run(mode, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			size := 4 << 20
			if mode == "small" {
				size = 128 << 10
			}
			w, _ := s.EnableAdaptiveSend(size, 1350, true, true)
			if mode == "fixed rate" {
				s.SetRateLimit(123456)
			}
			if mode == "fixed window" {
				s.SetWindowSize(128, 512)
			}
			k.minRTT, k.rx_srtt = 40, 40
			k.snd_una += 128
			k.retransmits++
			s.adjustSend(s.adaptive.next)
			wantWindow, wantRate := w/2, rate.Limit(size*64)
			if mode == "fixed rate" {
				wantRate = 123456
			}
			if mode == "fixed window" {
				wantWindow = w
			}
			if k.snd_wnd != wantWindow || s.rateLimiter.Load().Limit() != wantRate {
				t.Fatalf("window=%d rate=%v, want %d/%v", k.snd_wnd, s.rateLimiter.Load().Limit(), wantWindow, wantRate)
			}
		})
	}
}

func TestFECBurstCadence(t *testing.T) {
	start := uint32(math.MaxUint32 - 1)
	var p fecPair
	for range 19 {
		if p.ready(start, 0, 10) {
			t.Fatal("premature pair")
		}
	}
	if !p.ready(start+2, 0, 10) || !p.ready(start+4, 9, 10) || p.ready(start+5, 9, 10) {
		t.Fatal("sustained burst credit or expiry incorrect across clock wrap")
	}
	p = fecPair{}
	if !p.ready(start, 19, 10) {
		t.Fatal("two queued groups should interleave immediately")
	}
	if p.ready(start+3, 18, 10) {
		t.Fatal("burst credit survived the repair deadline")
	}
	for i := 1; i < 19; i++ {
		if p.ready(start+4, 0, 10) {
			t.Fatal("opened pair before two groups")
		}
	}
	if !p.ready(start+5, 0, 10) {
		t.Fatal("missed a dense burst across clock wrap")
	}
}

func TestFECSpacedWritesReleaseParity(t *testing.T) {
	e := newFECEncoder(10, 3, 0)
	var p fecPair
	for i := range 40 {
		// A long flight can contain many writes with a 10 ms gap between them.
		queued := 9 - i%10
		allow := p.ready(uint32(i/10*10), queued, 10)
		parity := p.encode(e, make([]byte, 40), allow, queued > 0)
		if p.left != 0 || (len(parity) == 3) != (queued == 0) {
			t.Fatalf("shard %d: pending %d, parity %d", i, p.left, len(parity))
		}
	}
}

func TestFECBurstRetryEvidence(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), chPostProcessing: make(chan sendRequest, 1)}
	s.SetWindowSize(128, 512)
	s.SetNoDelay(1, 10, 2, 1)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	k.rx_srtt, k.rx_rto = 40, 50
	k.snd_una, k.snd_nxt = math.MaxUint32-7, math.MaxUint32-7
	for range 20 {
		k.Send([]byte("payload"))
	}
	k.flush(IKCP_FLUSH_FULL)
	check := func(prefer bool) {
		t.Helper()
		if err := s.enqueuePostProcessing(sendRequest{}); err != nil {
			t.Fatal(err)
		}
		req := <-s.chPostProcessing
		if !req.interleave || req.preferPair != prefer {
			t.Fatalf("eligible=%v prefer=%v, want prefer=%v", req.interleave, req.preferPair, prefer)
		}
	}
	check(true)
	// A batch of timer expirations is not evidence of adjacent losses.
	for i := range 5 {
		k.snd_buf.at(i).resendts = currentMs() - 1
	}
	k.flush(IKCP_FLUSH_FULL)
	if s.adaptive.retryRun != 0 || s.adaptive.burstTicks != 0 {
		t.Fatal("timer batch counted as a loss run")
	}
	// Separate selective retries should switch to cadence-based grouping.
	for _, i := range []int{3, 5} {
		k.snd_buf.at(i).fastack = 2
	}
	k.flush(IKCP_FLUSH_FULL)
	check(false)
	// A run can span two ACK batches and the sequence number wrap.
	k.snd_buf.at(7).fastack = 2
	k.flush(IKCP_FLUSH_FULL)
	check(false)
	k.snd_buf.at(8).fastack = 2
	k.snd_buf.at(9).fastack = 2
	k.flush(IKCP_FLUSH_FULL)
	check(true)
	for range 16 {
		s.adjustSend(s.adaptive.next)
	}
	check(false)
	s.SetACKNoDelay(true)
	if err := s.enqueuePostProcessing(sendRequest{}); err != nil {
		t.Fatal(err)
	}
	if (<-s.chPostProcessing).interleave {
		t.Fatal("immediate ACK setting overridden")
	}
}

func TestAdaptiveUnpacedFECRTO(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
	s.SetNoDelay(1, 10, 2, 1)
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	for _, tc := range []struct {
		n         int
		srtt      int32
		rto, want uint32
	}{
		{1, 40, 50, 50}, {19, 40, 50, 50}, {20, 40, 50, 60}, {20, 12, 22, 25},
		{20, 8, 18, 18}, {128, 120, 130, 140}, {128, 40, 90, 90}, {20, 59985, 59995, IKCP_RTO_MAX},
	} {
		k.rx_srtt, k.rx_rto = tc.srtt, tc.rto
		if got := k.initialRTO(tc.n); got != tc.want {
			t.Fatalf("flight=%d srtt=%d rto=%d: got %d, want %d", tc.n, tc.srtt, tc.rto, got, tc.want)
		}
	}
	k.rx_srtt, k.rx_rto = 40, 50
	for range 20 {
		k.Send([]byte("a"))
	}
	k.flush(IKCP_FLUSH_FULL)
	first := k.snd_buf.at(0)
	if first.resendts-first.ts != 60 || first.rto != 50 {
		t.Fatal("changed the base RTO")
	}
	first.fastack = 2
	k.flush(IKCP_FLUSH_FULL)
	if first.xmit != 2 || first.resendts-first.ts != 50 {
		t.Fatal("fast retry inherited the first-send grace")
	}
	s.SetRateLimit(0)
	if k.initialRTO(20) != 50 {
		t.Fatal("manual limit retained the grace")
	}
}

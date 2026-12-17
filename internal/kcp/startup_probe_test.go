package kcp

import "testing"

func TestBusyStartupProbe(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int
		fec    bool
		want   uint32
	}{
		{"plain", 4 << 20, false, 256},
		{"paced FEC", 128 << 10, true, 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k}
			if tc.fec {
				s.fecEncoder = newFECEncoder(10, 3, 0)
				k.fecAckLimit = 10
			}
			s.SetWindowSize(128, 512)
			start, _ := s.EnableAdaptiveSend(tc.budget, 1350, true, true)
			k.rmt_wnd, k.minRTT, k.rx_srtt = 512, 30, 31
			for range 3 * start / 4 {
				k.snd_buf.Push(segment{xmit: 1})
			}
			k.snd_una = 15
			s.probeAfterACK(14)
			if k.snd_wnd != start {
				t.Fatal("probed with too few ACKs")
			}
			k.snd_una++
			a := s.adaptive
			a.queueDrop = true
			if a.startupProbe(k, 16) {
				t.Fatal("probed on local queue drop")
			}
			a.queueDrop = false
			k.rx_srtt = 38
			if a.startupProbe(k, 16) {
				t.Fatal("probed with inflated RTT")
			}
			k.rx_srtt = 31
			k.rmt_wnd = start
			if a.startupProbe(k, 16) {
				t.Fatal("ignored peer credit")
			}
			k.rmt_wnd = 512
			s.probeAfterACK(15)
			if k.snd_wnd != tc.want || a.speed != a.baseRate {
				t.Fatalf("window=%d, speed=%d", k.snd_wnd, a.speed)
			}
			s.SetRateLimit(0)
			if a.startupProbe(k, 16) {
				t.Fatal("probed with manual rate")
			}
		})
	}
}

func TestBusyTimeoutFeedback(t *testing.T) {
	for _, fec := range []bool{false, true} {
		k := NewKCP(1, nil)
		s := &UDPSession{kcp: k}
		budget := 4 << 20
		if fec {
			s.fecEncoder = newFECEncoder(10, 3, 0)
			k.fecAckLimit = 10
			budget = 128 << 10
		}
		s.SetWindowSize(128, 512)
		w, _ := s.EnableAdaptiveSend(budget, 1350, true, true)
		k.rmt_wnd, k.minRTT, k.rx_srtt = 512, 30, 31
		k.retransmits = 1
		if s.feedback(32) != sendBackoff {
			t.Fatal("ignored timeout on a quiet stream")
		}
		for range w / 2 {
			k.snd_buf.Push(segment{xmit: 1})
		}
		want := sendHold
		if fec {
			want = sendProgress
		}
		if s.feedback(32) != want {
			t.Fatalf("unexpected response to isolated timeout, FEC=%v", fec)
		}
		k.retransmits = 4
		if s.feedback(32) != sendBackoff {
			t.Fatal("ignored repeated timeouts")
		}
		k.retransmits = 1
		seg := segment{xmit: 1, rto: 40}
		if wait := k.flightRTO(&seg, 32); wait <= 40 || wait > 56 {
			t.Fatalf("unbounded wait %d", wait)
		}
		if k.flightRTO(&seg, 1) != 0 {
			t.Fatal("delayed a lone timeout")
		}
		seg.xmit++
		if k.flightRTO(&seg, 32) != 0 {
			t.Fatal("delayed a repeated timeout")
		}
	}
}

func TestPlainACKBatchAndTimeoutTail(t *testing.T) {
	acks := 0
	k := NewKCP(1, func([]byte, int) { acks++ })
	s := &UDPSession{kcp: k}
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	k.rx_srtt = 48
	push := func(sn uint32) {
		var b [IKCP_OVERHEAD]byte
		seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: sn, wnd: 512}
		seg.encode(b[:])
		if k.Input(b[:], IKCP_PACKET_REGULAR, false) != 0 {
			t.Fatal("invalid input")
		}
	}
	for sn := range uint32(8) {
		push(sn)
	}
	if acks != 1 {
		t.Fatalf("in-order ACK batches=%d", acks)
	}
	push(9)
	if acks != 2 {
		t.Fatal("did not signal first gap")
	}
	for sn := uint32(10); sn < 14; sn++ {
		push(sn)
	}
	if acks != 3 {
		t.Fatal("unexpected gap ACK batch")
	}
	for sn := range uint32(32) {
		k.snd_buf.Push(segment{sn: sn, xmit: 1})
	}
	b := &k.timeouts
	if b.delay(100, 32, 48) != 0 || b.delay(100, 32, 48) != 0 || b.delay(100, 32, 48) != 24 {
		t.Fatal("expected two probes and a bounded wait")
	}
	k.parse_una(31)
	if b.delay(101, 1, 48) != 0 {
		t.Fatal("deferred last packet after cumulative ACK")
	}
	k.parse_una(32)
	if b.used != 0 {
		t.Fatal("old budget survived its flight")
	}
}

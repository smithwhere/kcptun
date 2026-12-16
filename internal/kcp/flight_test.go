package kcp

import (
	"encoding/binary"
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

func TestSecondTimeoutProbe(t *testing.T) {
	// The first response can be lost in the same outage. Do not
	// release a window of retries when the second probe becomes due.
	for _, rtt := range []int32{13, 40, 110} {
		b := timeoutBudget{pacing: &sendControl{dataShards: 10, unlimited: true}}
		start := uint32(math.MaxUint32 - 10)
		probe := func(ms uint32) uint32 { return b.delay(start+ms, 128, rtt) }
		step := uint32(min(48, rtt))
		if probe(0) != 0 || probe(0) != step || probe(step-1) != 1 ||
			probe(step) != 0 || probe(step) != step || probe(2*step-1) != 1 {
			t.Fatalf("unexpected retry schedule at RTT %d", rtt)
		}
		for range 4 {
			if probe(2*step) != 0 {
				t.Fatal("deferred genuine losses beyond two probe rounds")
			}
		}
		if probe(2*step) != 1 {
			t.Fatal("released a full batch at the deadline")
		}
	}
	b := timeoutBudget{pacing: &sendControl{dataShards: 10, unlimited: true}}
	if b.delay(0, 80, 40) != 0 || b.delay(40, 80, 40) != 0 || b.delay(41, 1, 40) != 0 {
		t.Fatal("held a short tail after the second probe")
	}
}

func TestColdDuplexACK(t *testing.T) {
	for _, tc := range []struct {
		name           string
		flight, budget int
		want           int
	}{
		{"busy", 20, 4096, 1}, {"idle", 19, 4096, 0},
		{"small", 20, 128, 0}, {"short RTT", 20, 4096, 0},
		{"manual", 20, 4096, 0}, {"zero RTT", 20, 4096, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3)}
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(tc.budget<<10, 1350, true, true)
			for range tc.flight {
				k.snd_buf.Push(segment{sn: k.snd_nxt, xmit: 1, resendts: currentMs() + 200})
				k.snd_nxt++
			}
			switch tc.name {
			case "short RTT":
				k.update_ack(8)
			case "zero RTT":
				k.update_ack(0)
			case "manual":
				s.SetRateLimit(0)
			}
			p := fecPackets(t, 10, 3)
			for _, pkt := range p[:7] {
				s.kcpInput(pkt)
			}
			if sent != 0 {
				t.Fatal("early ACK")
			}
			s.kcpInput(p[7])
			if sent != tc.want {
				t.Fatalf("got %d ACKs, want %d", sent, tc.want)
			}
		})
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

// Drive real FEC data and parity through the session. Missing data may
// still arrive out of order after the receiver released selective ACKs.
func TestSpacedRecovery(t *testing.T) {
	for _, tc := range []string{"slow", "fast", "exhausted", "reordered", "other group", "idle"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := 0
				k := NewKCP(1, func([]byte, int) { sent++ })
				s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3), fecEncoder: newFECEncoder(10, 3, 0)}
				s.SetNoDelay(1, 10, 2, 1)
				s.EnableAdaptiveSend(4<<20, 1350, true, true)
				k.rx_srtt = 40
				for range 40 {
					k.snd_buf.Push(segment{sn: k.snd_nxt, xmit: 1, resendts: currentMs() + 200})
					k.snd_nxt++
				}
				a := s.adaptive
				a.noteGap(1)
				a.noteGap(1)
				p := fecPackets(t, 10, 3)
				s.kcpInput(p[1])
				if tc != "fast" && tc != "reordered" {
					time.Sleep(3 * time.Millisecond)
				}
				switch tc {
				case "exhausted", "reordered", "other group":
					s.kcpInput(p[4]) // Missing 0, 2, 3. Parity can still cover all three.
					if sent != 0 || !k.repairPending {
						t.Fatal("released a repairable gap")
					}
					if tc == "other group" {
						s.fecDecoder.gapGroup++
					}
					s.kcpInput(p[6]) // Missing 5 as well.
					if tc == "exhausted" {
						if sent != 1 || k.repairPending {
							t.Fatal("did not release the exhausted group")
						}
					} else if sent != 0 || !k.repairPending {
						t.Fatal("ignored reordering grace or used evidence from another group")
					}
					for _, i := range []int{0, 2, 3, 5, 7, 8, 10} {
						s.kcpInput(p[i])
					}
					if k.rcv_nxt != 10 || !s.fecDecoder.shardSet[0].complete {
						t.Fatal("late data did not permit a parity repair")
					}
					return
				}
				for _, packet := range p[2:11] {
					s.kcpInput(packet)
				}
				if sent != 1 || k.rcv_nxt != 10 {
					t.Fatal("repair was not acknowledged")
				}
				if tc == "fast" {
					if a.promptACKs != 0 {
						t.Fatal("fast repair accelerated ACKs")
					}
					return
				}
				if a.promptACKs != 10 {
					t.Fatalf("credit %d, want 10", a.promptACKs)
				}
				if tc == "idle" {
					s.adjustSend(a.next)
					if a.promptACKs != 0 {
						t.Fatal("unused credit carried over")
					}
					return
				}
				for i := range 11 {
					b := make([]byte, IKCP_OVERHEAD)
					seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: uint32(10 + i), wnd: 512}
					seg.encode(b)
					k.Input(b, IKCP_PACKET_REGULAR, false)
				}
				if sent != 11 || a.promptACKs != 0 || len(k.acklist) != 1 {
					t.Fatalf("sent %d, credit %d, pending %d", sent, a.promptACKs, len(k.acklist))
				}
			})
		})
	}
}

func TestCleanACK(t *testing.T) {
	for _, tc := range []string{"clean", "queue", "gap", "retry", "cut", "loss"} {
		t.Run(tc, func(t *testing.T) {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(4<<20, 1350, true, true)
			k.rx_srtt, k.fecAckLimit = 40, 10
			for range 80 {
				k.snd_buf.Push(segment{xmit: 1, resendts: currentMs() + 200})
			}
			a := s.adaptive
			switch tc {
			case "queue":
				a.queueDrop = true
			case "gap":
				a.noteGap(1)
			case "retry":
				k.retransmits++
			case "cut":
				a.speed /= 2
			case "loss":
				a.hadLoss = true
			}
			k.ack_push(0, 1)
			k.flush(flushEvent)
			if (sent == 0) != (tc == "clean") {
				t.Fatal("unexpected batching")
			}
			k.flush(IKCP_FLUSH_FULL)
			if sent != 1 || len(k.acklist) != 0 {
				t.Fatal("timer did not release ACK")
			}
		})
	}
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
		{"ample credit", 96, 1024, 512}, {"partial with credit", 95, 1024, 256},
		{"credit below double probe", 96, 767, 384}, {"credit at double probe", 96, 768, 512},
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

// Rising RTT may defer the first expiry, but never past the original
// transmission's cap. ACK-driven recovery can interrupt that wait.
func TestFlightRTORecheck(t *testing.T) {
	for _, tc := range []string{"deadline", "fast", "manual"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := NewKCP(1, func([]byte, int) {})
				s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
				s.SetNoDelay(1, 10, 2, 1)
				s.SetWindowSize(128, 512)
				s.EnableAdaptiveSend(4<<20, 1350, true, true)
				k.rx_srtt, k.rx_rto, k.fecAckLimit = 40, 50, 10
				if k.initialRTO(19) != 50 || k.initialRTO(20) != 90 || k.initialRTO(79) != 90 || k.initialRTO(80) != 60 {
					t.Fatal("unexpected flight boundary")
				}
				k.rmt_wnd = 0
				if k.initialRTO(20) != 60 {
					t.Fatal("extended a closed remote window")
				}
				k.rmt_wnd = 128
				for range 20 {
					k.Send([]byte{1})
				}
				k.flush(flushEvent)
				first := k.snd_buf.at(0)
				start := first.ts
				check := func(delay uint32) {
					t.Helper()
					if first.resendts-start != delay || first.rto != 50 || k.retransmits != 0 || k.timeouts.used != 0 {
						t.Fatalf("deadline=%d base=%d retries=%d budget=%d", first.resendts-start, first.rto, k.retransmits, k.timeouts.used)
					}
				}
				check(90)
				k.rx_rto = 95
				time.Sleep(90 * time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				check(95)
				switch tc {
				case "fast":
					first.fastack = 2
					k.flush(IKCP_FLUSH_FULL)
					if k.ackRetries != 1 || first.xmit != 2 || first.resendts-first.ts != 95 || k.flightRTO(first, 20) != 0 {
						t.Fatal("delayed a fast retransmission")
					}
				case "manual":
					s.SetRateLimit(0)
					if first.resendts-start != 50 || k.flightRTO(first, 20) != 0 {
						t.Fatal("retained a deadline after switching to manual pacing")
					}
				default:
					k.rx_rto = 200
					time.Sleep(5 * time.Millisecond)
					k.flush(flushEvent)
					check(100)
					time.Sleep(5 * time.Millisecond)
					k.flush(IKCP_FLUSH_FULL)
					if first.xmit != 2 || k.retransmits != 2 || k.ackRetries != 0 {
						t.Fatal("failed to send the two timeout probes at the cap")
					}
				}
			})
		})
	}
}

func TestModerateTimeoutProbe(t *testing.T) {
	for _, tc := range []struct {
		n         int
		unlimited bool
		wait      uint32
	}{{19, true, 10}, {20, true, 40}, {39, false, 10}, {40, false, 40}} {
		b := timeoutBudget{pacing: &sendControl{unlimited: tc.unlimited, dataShards: 10}}
		probe := func(ms uint32) uint32 { return b.delay(ms, tc.n, 40) }
		if probe(0) != 0 || probe(0) != 0 || probe(0) != tc.wait {
			t.Fatalf("wrong probe schedule for %+v", tc)
		}
		if tc.wait == 40 && (probe(80) != 0 || probe(80) != 0 || probe(80) != 1) {
			t.Fatal("a late callback restarted the probe instead of draining")
		}
	}
}

func shortWriteSession(capacity int) *UDPSession {
	s := &UDPSession{fecEncoder: newFECEncoder(10, 3, 0), headerSize: fecHeaderSizePlus2, chPostProcessing: make(chan sendRequest, capacity)}
	s.kcp = NewKCP(1, func(b []byte, n int) {
		v := defaultBufferPool.Get()[:s.headerSize+n]
		copy(v[s.headerSize:], b[:n])
		s.enqueuePostProcessing(sendRequest{buffer: v})
	})
	s.SetNoDelay(1, 10, 2, 1)
	s.SetWindowSize(128, 512)
	s.EnableAdaptiveSend(4<<20, 1350, true, true)
	k := s.kcp
	k.rmt_wnd = 128
	k.rx_srtt, k.rx_rto, k.fecAckLimit, k.fecGap = 40, 50, 10, 1
	for range 3 {
		s.adaptive.noteGap(1)
	}
	return s
}

func TestShortWriteParity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := shortWriteSession(64)
		k := s.kcp
		peer := &UDPSession{kcp: NewKCP(1, func([]byte, int) {}), fecDecoder: newFECDecoder(10, 3)}
		peer.kcp.WndSize(128, 128)
		// Fill three normal codewords and lose the next, short PUSH.
		write := func(n int) {
			t.Helper()
			if got, err := s.Write(make([]byte, n)); got != n || err != nil {
				t.Fatalf("write=%d err=%v", got, err)
			}
		}
		write(30 * int(k.mss))
		write(32)
		if len(s.chPostProcessing) != 40 || k.snd_nxt != 31 || s.fecSlot != 0 {
			t.Fatal("short write did not close the group")
		}
		for i := range 40 {
			r := <-s.chPostProcessing
			if i > 30 {
				p := r.buffer[s.headerSize:]
				if len(p) != IKCP_OVERHEAD || p[4] != IKCP_CMD_WINS || binary.LittleEndian.Uint32(p[12:]) == 0 {
					t.Fatal("unexpected window advertisement")
				}
			}
			ecc := s.fecEncoder.encode(r.buffer, maxFECEncodeLatency)
			if i != 30 {
				peer.kcpInput(r.buffer)
			}
			for _, v := range ecc {
				peer.kcpInput(v)
			}
			defaultBufferPool.Put(r.buffer)
		}
		if peer.kcp.rcv_nxt != 31 || peer.kcp.rcv_queue.Len() != 31 || peer.kcp.rcv_queue.at(30).data == nil || len(peer.kcp.rcv_queue.at(30).data) != 32 {
			t.Fatal("parity failed to recover the short write")
		}
		write(1)
		if len(s.chPostProcessing) != 1 {
			t.Fatal("reused the short-write credit")
		}
		time.Sleep(9 * time.Millisecond)
		s.adjustSend(time.Now())
		if len(s.chPostProcessing) != 1 {
			t.Fatal("closed before one idle tick")
		}
		time.Sleep(time.Millisecond)
		s.adjustSend(time.Now())
		if len(s.chPostProcessing) != 10 || s.adaptive.tailTicks != 0 {
			t.Fatal("did not close the idle tail once")
		}
		write(1)
		time.Sleep(10 * time.Millisecond)
		s.adjustSend(time.Now())
		if len(s.chPostProcessing) != 11 {
			t.Fatal("idle write renewed its own credit")
		}
		for len(s.chPostProcessing) > 0 {
			defaultBufferPool.Put((<-s.chPostProcessing).buffer)
		}
	})
}

func TestShortWriteGuards(t *testing.T) {
	for _, tc := range []string{"manual", "immediate", "duplicate", "pressure", "burst", "repeated retries", "no credit", "no peer credit", "limited queue", "oob"} {
		t.Run(tc, func(t *testing.T) {
			s := shortWriteSession(10)
			a, k := s.adaptive, s.kcp
			for range 20 {
				k.snd_buf.Push(segment{xmit: 1, sn: k.snd_nxt, resendts: currentMs() + 200})
				k.snd_nxt++
			}
			a.tailBytes = 30 * int(k.mss)
			switch tc {
			case "manual":
				s.SetRateLimit(0)
			case "immediate":
				s.SetACKNoDelay(true)
			case "duplicate":
				s.SetDUP(1)
			case "pressure":
				a.queueDrop = true
			case "burst":
				a.tailTicks = 2
				a.noteGap(4)
			case "repeated retries":
				a.tailTicks = 2
				for _, sn := range []uint32{1, 2, 3, 8, 9, 10} {
					a.noteRetry(sn)
				}
			case "no credit":
				a.tailBytes = 0
			case "no peer credit":
				k.rmt_wnd = 0
			case "limited queue":
				s.chPostProcessing = make(chan sendRequest, 9)
			case "oob":
				if err := s.enqueuePostProcessing(sendRequest{oob: true}); err != nil || s.fecSlot != 0 {
					t.Fatal("OOB consumed a shard position")
				}
				<-s.chPostProcessing
				return
			}
			if _, err := s.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			want := 1
			if tc == "no peer credit" {
				want = 0
			}
			if n := len(s.chPostProcessing); n != want || a.tailTicks != 0 || s.fecSlot != want {
				t.Fatalf("got %d outputs, slot=%d ticks=%d", n, s.fecSlot, a.tailTicks)
			}
			for len(s.chPostProcessing) > 0 {
				defaultBufferPool.Put((<-s.chPostProcessing).buffer)
			}
		})
	}
}

// The peer may have less parity than the local encoder.
func TestShortWriteGapPair(t *testing.T) {
	for _, p := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			s := shortWriteSession(16)
			k := s.kcp
			s.fecDecoder = newFECDecoder(10, p)
			s.adaptive.tailTicks = 2
			for range 20 {
				k.snd_buf.Push(segment{xmit: 1, sn: k.snd_nxt, resendts: currentMs() + 200})
				k.snd_nxt++
			}
			s.kcpInput(fecPackets(t, 10, p)[2])
			k.flush(IKCP_FLUSH_FULL)
			if k.interleavedFEC() || len(s.chPostProcessing) != 2-p {
				t.Fatalf("wrong ACK policy with %d parity shards", p)
			}
			time.Sleep(10 * time.Millisecond)
			k.flush(IKCP_FLUSH_FULL)
			if len(s.chPostProcessing) != 1 {
				t.Fatal("missed the repair deadline")
			}
			defaultBufferPool.Put((<-s.chPostProcessing).buffer)
		})
	}
}

package kcp

import (
	"bytes"
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"
)

func TestManualPacedTailAfterRefill(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    manualPacing
		wait uint32
	}{
		// Two 1024-byte datagrams at 16 KiB/s, plus one 10 ms ACK tick.
		{"plain", manualPacing{rate: 16384}, 135},
		// Include 28 bytes of framing and 10+3 parity in both directions.
		{"fec", manualPacing{rate: 16384, overhead: 28, data: 10, parity: 3}, 344},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := NewKCP(1, func([]byte, int) {})
				k.NoDelay(1, 10, 2, 1)
				k.setManualPacing(tc.p)
				k.snd_una, k.snd_nxt = ^uint32(15), ^uint32(15)
				for range 36 {
					k.Send(make([]byte, 1000))
				}
				k.flush(IKCP_FLUSH_FULL)
				time.Sleep(200 * time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				tail := k.snd_buf.at(30)
				if tail.xmit != 1 || tail.resendts-tail.ts < 4000 {
					t.Fatal("missing initial pacing allowance")
				}
				ack := func(una uint32) {
					t.Helper()
					var buf [IKCP_OVERHEAD]byte
					seg := segment{conv: 1, cmd: IKCP_CMD_ACK, ts: tail.ts, sn: una - 1, una: una, wnd: 32}
					seg.encode(buf[:])
					if k.Input(buf[:], IKCP_PACKET_REGULAR, false) != 0 {
						t.Fatal("invalid ACK")
					}
				}
				time.Sleep(50 * time.Millisecond)
				// The first ACK releases four queued frames. The next one
				// leaves two losses from the original flight across SN wrap.
				ack(k.snd_una + 4)
				ack(k.snd_una + 26)
				if k.snd_buf.Len() != 6 || k.snd_buf.at(0) != tail {
					t.Fatal("expected two tail losses and four new segments")
				}
				for i := range 2 {
					if got := k.snd_buf.at(i).resendts - currentMs(); got != tc.wait {
						t.Fatalf("tail %d waits %d ms, want %d", i, got, tc.wait)
					}
				}
				time.Sleep(time.Duration(tc.wait-1) * time.Millisecond)
				ack(k.snd_una)
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != 0 {
					t.Fatal("retried before the revised deadline")
				}
				time.Sleep(time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != 2 || tail.xmit != 2 || tail.rto <= 200 {
					t.Fatalf("retries=%d xmit=%d rto=%d", k.retransmits, tail.xmit, tail.rto)
				}
			})
		})
	}
}

func TestManualPacedTailAcrossTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		k.NoDelay(1, 10, 2, 1)
		k.setManualPacing(manualPacing{rate: 16384})
		for range 62 {
			k.Send(make([]byte, 1000))
		}
		k.flush(IKCP_FLUSH_FULL)
		for _, una := range []uint32{10, 20, 30} {
			// Allow each refill to reach its own first expiry between ACKs.
			time.Sleep(250 * time.Millisecond)
			k.flush(IKCP_FLUSH_FULL)
			k.parse_una(una)
			k.shrink_buf()
			k.flush(IKCP_FLUSH_FULL)
		}
		if wait := k.snd_buf.at(0).resendts - currentMs(); wait != 135 {
			t.Fatalf("a refill deferred the original tail by %d ms", wait)
		}
		k.parse_una(50)
		if wait := k.snd_buf.at(0).resendts - currentMs(); wait != 135 {
			t.Fatalf("did not track the second flight, wait=%d ms", wait)
		}
	})
}

func TestManualPacedTailBurstCredit(t *testing.T) {
	for _, tc := range []struct {
		name string
		tail int
		wait uint32
	}{
		{"single", 1, 30},
		{"pair", 2, 30},
		{"splitACK", 2, 30},
		{"largeTail", 3, 198},
		{"queued", 2, 135},
		{"insufficientCredit", 2, 135},
		{"refill", 2, 135},
		{"closedWindow", 2, 135},
		{"jitter", 2, 80},
		{"slowTick", 2, 60},
		{"retry", 2, 260},
		{"fec", 2, 344},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := NewKCP(1, func([]byte, int) {})
				k.NoDelay(1, 10, 2, 1)
				s := &UDPSession{kcp: k, chPostProcessing: make(chan sendRequest, 1)}
				if tc.name == "fec" {
					s.headerSize, s.fecEncoder = 28, newFECEncoder(10, 3, 0)
				}
				s.SetRateLimit(16384)
				for range 32 {
					k.Send(make([]byte, 1000))
				}
				k.flush(IKCP_FLUSH_FULL)
				// The worker is still busy at the first timeout. Only the
				// subsequent cumulative ACK may shorten this deadline.
				s.chPostProcessing <- sendRequest{}
				time.Sleep(200 * time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				<-s.chPostProcessing
				time.Sleep(50 * time.Millisecond)
				limiter := s.rateLimiter.Load()
				switch tc.name {
				case "splitACK":
					k.parse_una(29)
					k.shrink_buf()
					k.update_ack(250)
				case "queued":
					s.chPostProcessing <- sendRequest{}
				case "insufficientCredit", "refill":
					credit := 4095
					if tc.name == "refill" {
						k.parse_una(16)
						k.shrink_buf()
						k.Send(make([]byte, 1000))
						k.flush(IKCP_FLUSH_FULL)
						credit += mtuLimit
					}
					if !limiter.AllowN(time.Now(), limiter.Burst()-credit) {
						t.Fatal("could not charge the previous burst")
					}
				case "closedWindow":
					k.rmt_wnd = 0
				case "jitter":
					k.rx_srtt, k.rx_rttvar, k.minRTT = 250, 80, 150
				case "slowTick":
					k.NoDelay(1, 30, 2, 1)
				case "retry":
					k.snd_buf.at(30).xmit, k.snd_buf.at(31).xmit = 2, 2
				}
				before := limiter.Tokens()
				una := uint32(32 - tc.tail)
				k.parse_una(una)
				k.shrink_buf()
				if limiter.Tokens() != before {
					t.Fatal("ACK handling changed rate credit")
				}
				for i := range tc.tail {
					if got := k.snd_buf.at(i).resendts - currentMs(); got != tc.wait {
						t.Fatalf("tail %d waits %d ms, want %d", i, got, tc.wait)
					}
				}
				time.Sleep(time.Duration(tc.wait-1) * time.Millisecond)
				k.parse_una(una)
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != 0 {
					t.Fatal("premature retransmission")
				}
				time.Sleep(time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != uint64(tc.tail) {
					t.Fatalf("retransmissions=%d, want %d", k.retransmits, tc.tail)
				}
			})
		})
	}
}

func TestManualInitialTailProbes(t *testing.T) {
	for _, tc := range []struct {
		name string
		want uint64
	}{
		{"burst", 2},
		{"fundedRefill", 2},
		{"unfundedRefill", 0},
		{"smallFlight", 0},
		{"shortTail", 0},
		{"emptyTail", 0},
		{"congestionControl", 0},
		{"queueFull", 0},
		{"noCredit", 0},
		{"closedWindow", 0},
		{"selectiveACK", 0},
		{"priorRTT", 0},
		{"fec", 0},
		{"highRate", 0},
		{"spaced", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := NewKCP(1, func([]byte, int) {})
				k.NoDelay(1, 10, 2, 1)
				k.SetMtu(1024)
				s := &UDPSession{kcp: k, chPostProcessing: make(chan sendRequest, 1)}
				if tc.name == "fec" {
					s.fecEncoder = newFECEncoder(10, 3, 0)
				}
				s.SetRateLimit(16384)
				if tc.name == "highRate" {
					s.SetRateLimit(128 << 10)
				}
				count := 32
				switch tc.name {
				case "smallFlight":
					count = 15
				case "fundedRefill":
					count = 36
				case "unfundedRefill":
					count = 64
				case "congestionControl":
					k.NoDelay(1, 10, 2, 0)
					k.cwnd = 32
				}
				start := time.Now()
				for i := range count {
					if tc.name == "spaced" && i == 30 {
						k.flush(IKCP_FLUSH_FULL)
						time.Sleep(11 * time.Millisecond)
					}
					k.Send(make([]byte, 1000))
				}
				k.flush(IKCP_FLUSH_FULL)
				limiter := s.rateLimiter.Load()
				time.Sleep(time.Until(start.Add(199 * time.Millisecond)))
				switch tc.name {
				case "shortTail", "emptyTail":
					seg := k.snd_buf.at(31)
					if tc.name == "shortTail" {
						seg.data = seg.data[:100]
					} else {
						seg.data = seg.data[:0]
					}
				case "fundedRefill", "unfundedRefill":
					if k.snd_queue.Len() != count-32 || !limiter.AllowN(time.Now(), 32*1024) {
						t.Fatal("expected a charged startup burst and a pending refill")
					}
				case "queueFull":
					s.chPostProcessing <- sendRequest{}
				case "noCredit":
					if !limiter.AllowN(time.Now(), limiter.Burst()) {
						t.Fatal("failed to drain bucket")
					}
				case "closedWindow":
					k.rmt_wnd = 0
				case "selectiveACK":
					k.parse_ack(31)
				case "priorRTT":
					k.update_ack(135)
				}
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != 0 {
					t.Fatal("retried before the base RTO")
				}
				time.Sleep(time.Millisecond)
				before := limiter.Tokens()
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != tc.want || limiter.Tokens() != before {
					t.Fatalf("retries=%d, want %d without reserving tokens", k.retransmits, tc.want)
				}
				if tc.want > 0 {
					for i := range 32 {
						seg := k.snd_buf.at(i)
						if i < 30 && seg.xmit != 1 || i >= 30 && (seg.xmit != 2 || seg.rto <= 200) {
							t.Fatalf("segment %d xmit=%d rto=%d", i, seg.xmit, seg.rto)
						}
					}
					time.Sleep(50 * time.Millisecond)
					k.parse_una(30)
					k.shrink_buf()
					k.parse_una(30)
					k.flush(IKCP_FLUSH_FULL)
					if k.retransmits != 2 {
						t.Fatal("delayed ACK triggered a second tail probe")
					}
				}
			})
		})
	}
}

func TestManualPacedPairBeforeTimeout(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ackMS       int
		wantRetries uint64
	}{
		{"early", 120, 2},
		{"fullGrace", 170, 2},
		{"shortGrace", 171, 0},
		{"queued", 120, 0},
		{"refillCredit", 120, 0},
		{"fec", 120, 0},
		{"lateDelivery", 120, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := NewKCP(1, func([]byte, int) {})
				k.NoDelay(1, 10, 2, 1)
				s := &UDPSession{kcp: k, chPostProcessing: make(chan sendRequest, 1)}
				if tc.name == "fec" {
					s.fecEncoder = newFECEncoder(10, 3, 0)
				}
				s.SetRateLimit(16384)
				for range 36 {
					k.Send(make([]byte, 1000))
				}
				k.flush(IKCP_FLUSH_FULL)
				time.Sleep(time.Duration(tc.ackMS) * time.Millisecond)
				if tc.name == "queued" {
					s.chPostProcessing <- sendRequest{}
				}
				limiter := s.rateLimiter.Load()
				if tc.name == "refillCredit" && !limiter.AllowN(time.Now(), limiter.Burst()-(4095+4*mtuLimit)) {
					t.Fatal("failed to charge the earlier batch")
				}
				before := limiter.Tokens()
				k.parse_una(30)
				k.shrink_buf()
				k.flush(IKCP_FLUSH_FULL)
				if k.snd_buf.Len() != 6 || limiter.Tokens() != before {
					t.Fatal("expected a four-packet refill without any ACK-side debit")
				}
				time.Sleep(time.Duration(199-tc.ackMS) * time.Millisecond)
				if tc.name == "lateDelivery" {
					k.parse_una(32)
					k.shrink_buf()
				}
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != 0 {
					t.Fatal("retransmission before the base timeout")
				}
				time.Sleep(time.Millisecond)
				k.flush(IKCP_FLUSH_FULL)
				if k.retransmits != tc.wantRetries {
					t.Fatalf("at 200 ms retransmissions=%d, want %d", k.retransmits, tc.wantRetries)
				}
			})
		})
	}
}

func TestFirstPassiveUpdateInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			first, passive bool
			tick, want     int
		}{
			{"fast", true, true, 10, 10},
			{"medium", true, true, 40, 40},
			{"default", true, true, 100, 100},
			{"slower", true, true, 200, 100},
			{"closed", true, true, 0, 0},
			{"client", true, false, 10, 100},
			{"steady", false, true, 10, 100},
		} {
			s := &UDPSession{kcp: NewKCP(1, func([]byte, int) {}), die: make(chan struct{})}
			if tc.passive {
				s.l = &Listener{}
			}
			// Drive the scheduler's pending tasks without a background
			// worker so SetNoDelay always races just after the first flush.
			sched := new(TimedSched)
			start := time.Now()
			s.updateOnce(sched, tc.first)
			if len(sched.prependTasks) != 1 {
				t.Fatalf("%s: expected one pending update", tc.name)
			}
			if tc.tick == 0 {
				close(s.die)
			} else {
				s.SetNoDelay(1, tc.tick, 2, 1)
			}
			if tc.first && tc.passive {
				check := sched.prependTasks[0]
				sched.prependTasks = nil
				if check.ts.Sub(start) != 10*time.Millisecond {
					t.Fatalf("%s: wrong startup interval", tc.name)
				}
				time.Sleep(time.Until(check.ts))
				check.execute()
			}
			if tc.want == 0 {
				if len(sched.prependTasks) != 0 {
					t.Fatal("rescheduled a closed session")
				}
				continue
			}
			if len(sched.prependTasks) != 1 || sched.prependTasks[0].ts.Sub(start) != time.Duration(tc.want)*time.Millisecond {
				t.Fatalf("%s: expected one tick at %d ms", tc.name, tc.want)
			}
		}
	})
}

func TestManualPacedFECExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		k.NoDelay(1, 10, 2, 1)
		k.setManualPacing(manualPacing{rate: 256 << 10, data: 10, parity: 3})
		k.rx_srtt, k.rx_rto = 300, 400
		if k.pacedRepairWait(9) != 0 || k.pacedRepairWait(10) != 50 {
			t.Fatal("unexpected repair allowance")
		}
		for range 10 {
			k.Send([]byte{1})
		}
		k.flush(IKCP_FLUSH_FULL)
		time.Sleep(400 * time.Millisecond)
		k.rx_rto = 900
		k.flush(IKCP_FLUSH_FULL)
		seg := k.snd_buf.at(0)
		if seg.resendts-seg.ts != 500 || seg.rto != 400 || seg.xmit != 1 {
			t.Fatal("repair wait must be bounded by the original send")
		}
		time.Sleep(100 * time.Millisecond)
		k.flush(IKCP_FLUSH_FULL)
		if seg.xmit != 2 || seg.rto != 850 {
			t.Fatal("repair wait changed the normal timeout backoff")
		}
	})
}

func TestRTTOnlyForFreshACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := NewKCP(1, func([]byte, int) {})
		k.NoDelay(1, 10, 2, 1)
		for range 3 {
			k.Send([]byte{1})
		}
		k.flush(IKCP_FLUSH_FULL)
		ack := func(sn, una uint32) []byte {
			b := make([]byte, IKCP_OVERHEAD)
			seg := segment{conv: 1, cmd: IKCP_CMD_ACK, sn: sn, una: una, ts: currentMs(), wnd: 32}
			seg.encode(b)
			return b
		}
		first, selective := ack(0, 1), ack(2, 1)
		time.Sleep(20 * time.Millisecond)
		k.Input(first, IKCP_PACKET_REGULAR, false)
		if k.rx_srtt != 20 || k.rx_rto != 60 {
			t.Fatalf("lost cumulative ACK sample: srtt=%d rto=%d", k.rx_srtt, k.rx_rto)
		}
		// A later out-of-window timestamp in the same datagram must not
		// replace the preceding valid selective sample.
		stale := ack(3, 1)
		time.Sleep(20 * time.Millisecond)
		k.Input(append(selective, stale...), IKCP_PACKET_REGULAR, false)
		if k.rx_srtt != 22 {
			t.Fatal("lost selective ACK sample")
		}
		rto := k.rx_rto
		k.minRTT = -1
		time.Sleep(180 * time.Millisecond)
		for _, b := range [][]byte{first, selective, stale} {
			k.Input(b, IKCP_PACKET_REGULAR, false)
		}
		if k.minRTT != -1 || k.rx_srtt != 22 || k.rx_rto != rto {
			t.Fatal("duplicate or out-of-window ACK changed RTT estimates")
		}
	})
}

func TestFECAutotuneShardBoundary(t *testing.T) {
	if newFECDecoder(254, 3) != nil {
		t.Fatal("accepted a group larger than the 256-shard bitmap")
	}
	for _, data := range []int{252, 253} {
		dec := newFECDecoder(10, 3)
		packets := fecPackets(t, data, 3)
		// Seed one complete parity/data period and supply the next edge.
		// The next group must be able to recover the missing first packet.
		start := uint32(data + 3)
		for i := data - 1; i < 2*data+3; i++ {
			dec.autoTune.Sample(i%(data+3) < data, uint32(i))
		}
		edge := bytes.Clone(packets[data])
		binary.LittleEndian.PutUint32(edge, start+uint32(data))
		dec.shouldTune = true
		dec.decode(edge)
		if dec.shouldTune || dec.dataShards != data || dec.parityShards != 3 {
			t.Fatalf("failed to detect %d+3", data)
		}
		var got [][]byte
		for i := 1; i <= data; i++ {
			binary.LittleEndian.PutUint32(packets[i], start+uint32(data+3+i))
			got = dec.decode(packets[i])
		}
		if len(got) != 1 || !bytes.HasPrefix(got[0], packets[0].data()) {
			t.Fatalf("bad repair at %d+3", data)
		}
		defaultBufferPool.Put(got[0])
	}
}

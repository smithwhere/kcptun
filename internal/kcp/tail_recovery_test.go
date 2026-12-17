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

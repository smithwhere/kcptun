package kcp

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

// Encode real, unequal-length KCP datagrams so a parity repair exercises
// the same variable-length headers, padding and buffer ownership as UDP.
func fecPackets(t *testing.T, data, parity int) []fecPacket {
	t.Helper()
	enc := newFECEncoder(data, parity, 0)
	var packets []fecPacket
	for i := range data {
		body := bytes.Repeat([]byte{byte(i + 1)}, 1+i)
		p := make([]byte, fecHeaderSizePlus2+IKCP_OVERHEAD+len(body))
		seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: uint32(i), wnd: 32, data: body}
		copy(seg.encode(p[fecHeaderSizePlus2:]), body)
		ecc := enc.encode(p, math.MaxUint32)
		packets = append(packets, p)
		for _, shard := range ecc {
			packets = append(packets, bytes.Clone(shard))
		}
	}
	if len(packets) != data+parity {
		t.Fatal("missing parity")
	}
	return packets
}

func TestAdaptiveFECGap(t *testing.T) {
	packets := fecPackets(t, 4, 2)
	for _, tc := range []string{"repair", "timer", "gap limit", "burst", "immediate", "fixed pacing", "fixed window"} {
		t.Run(tc, func(t *testing.T) {
			var sent [][]byte
			k := NewKCP(1, func(p []byte, n int) { sent = append(sent, bytes.Clone(p[:n])) })
			k.NoDelay(0, 30, 2, 1)
			s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(4, 2)}
			s.EnableAdaptiveSend(128<<10, 1350, true, true)
			switch tc {
			case "burst":
				s.kcpInput(packets[2])
				k.flush(flushEvent)
				if len(sent) != 1 || len(k.acklist) != 0 {
					t.Fatal("delayed a multi-segment gap")
				}
				return
			case "immediate":
				s.SetACKNoDelay(true)
			case "fixed pacing":
				s.SetRateLimit(0)
			case "fixed window":
				s.SetWindowSize(16, 32)
			}
			// Lose packet 0. Outgoing activity should not signal a loss
			// before the parity has a chance to close this small gap.
			s.kcpInput(packets[1])
			if tc != "immediate" {
				k.flush(flushEvent)
			}
			switch tc {
			case "immediate", "fixed pacing", "fixed window":
				if len(sent) != 1 || len(k.acklist) != 0 {
					t.Fatal("manual setting failed to release ACK")
				}
				return
			}
			s.kcpInput(packets[2])
			s.kcpInput(packets[3])
			k.flush(IKCP_FLUSH_ACKONLY)
			if len(sent) != 0 || len(k.acklist) != 3 {
				t.Fatal("lost or prematurely sent selective ACKs")
			}
			switch tc {
			case "timer":
				k.flush(IKCP_FLUSH_FULL)
				if len(sent) != 1 || len(sent[0]) != 3*IKCP_OVERHEAD || len(k.acklist) != 0 {
					t.Fatal("timer did not release ACKs for persistent gap")
				}
			case "gap limit":
				// A new group is arriving and both parity packets were lost.
				p := bytes.Clone(packets[1])
				binary.LittleEndian.PutUint32(p, 6)
				binary.LittleEndian.PutUint32(p[fecHeaderSizePlus2+IKCP_SN_OFFSET:], 4)
				s.kcpInput(p)
				k.flush(flushEvent)
				if len(sent) != 1 || len(sent[0]) != 4*IKCP_OVERHEAD {
					t.Fatal("unresolved gap held past the limit")
				}
			case "repair":
				s.kcpInput(packets[4])
				s.kcpInput(packets[5]) // late parity
				if len(sent) != 1 || len(sent[0]) != IKCP_OVERHEAD || sent[0][4] != IKCP_CMD_ACK ||
					binary.LittleEndian.Uint32(sent[0][16:]) != 4 {
					t.Fatal("expected a cumulative ACK through the repaired group")
				}
				var dst [4]byte
				for i := range 4 {
					n := k.Recv(dst[:])
					if n != i+1 || !bytes.Equal(dst[:n], bytes.Repeat([]byte{byte(i + 1)}, n)) {
						t.Fatalf("bad payload at %d", i)
					}
				}
			}
		})
	}
}

func TestFECGroupReuse(t *testing.T) {
	dec := newFECDecoder(4, 2)
	p := fecPackets(t, 4, 2)
	// Cross the encoder's wrap point with one incomplete group. Recover
	// two losses with parity arriving first, then receive late originals.
	binary.LittleEndian.PutUint32(p[0], dec.paws-6)
	dec.decode(p[0])
	old := dec.shardSet[dec.paws/6-1]
	if old == nil {
		t.Fatal("missing group at wrap")
	}
	binary.LittleEndian.PutUint32(p[0], 0)
	for _, i := range []int{5, 5, 1, 3} {
		if len(dec.decode(p[i])) != 0 {
			t.Fatal("reconstructed without a quorum")
		}
	}
	got := dec.decode(p[4])
	if len(got) != 2 {
		t.Fatalf("recovered %d packets", len(got))
	}
	for i, b := range got {
		want := p[2*i].data()
		if len(b) < len(want) || !bytes.Equal(b[:len(want)], want) {
			t.Fatal("wrong recovered bytes")
		}
		defaultBufferPool.Put(b)
	}
	for _, x := range p {
		if len(dec.decode(x)) != 0 || len(dec.shardSet[0].packets) != 0 {
			t.Fatal("late packets reopened a completed group")
		}
	}
	for i := uint32(1); i <= maxShardSets+2; i++ {
		binary.LittleEndian.PutUint32(p[0], 6*i)
		dec.decode(p[0])
		if len(dec.shardSet) > maxShardSets+1 {
			t.Fatal("decoder exceeded retained group limit")
		}
	}
	if dec.group(0) != nil || len(old.packets) != 1 {
		t.Fatal("stale group accepted or storage not reset")
	}
	var g fecGroup
	for i := uint32(0); i < 256; i++ {
		if !g.mark(i) || g.mark(i) {
			t.Fatalf("duplicate tracking at %d", i)
		}
	}
}

func TestSelectiveACKWrapAndDuplicates(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	k.snd_una, k.snd_nxt = math.MaxUint32-6, math.MaxUint32-6
	k.snd_buf = NewRingBuffer[segment](8)
	send := func(n int) {
		for range n {
			k.Send([]byte{1})
		}
		k.flush(flushEvent)
	}
	send(6)
	k.parse_una(math.MaxUint32 - 1)
	k.shrink_buf()
	send(3) // the ring and the sequence numbers both wrap
	ack := func(sn uint32) {
		t.Helper()
		var b [IKCP_OVERHEAD]byte
		a := segment{conv: 1, cmd: IKCP_CMD_ACK, ts: currentMs(), sn: sn, una: k.snd_una, wnd: 32}
		a.encode(b[:])
		if k.Input(b[:], IKCP_PACKET_REGULAR, false) != 0 {
			t.Fatal("bad ACK")
		}
	}
	ack(0)
	ack(0)
	ack(k.snd_una - 1)
	ack(k.snd_nxt)
	if k.snd_buf.at(2).acked != 1 || k.snd_buf.at(0).fastack != 1 || k.retransmits != 0 {
		t.Fatal("duplicate or out-of-window ACK counted as fresh evidence")
	}
	ack(1)
	if k.retransmits != 2 || k.ackRetries != 2 || k.snd_buf.at(2).xmit != 1 {
		t.Fatal("distinct ACKs did not retransmit exactly the two holes")
	}
}

func TestResendScan(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	send := func() { k.Send([]byte{1}); k.flush(flushEvent) }
	send()
	first := k.snd_buf.at(0)
	k.scanAfter = currentMs() + 10
	limit := k.scanAfter
	send()
	if _itimediff(k.scanAfter, limit) > 0 && _itimediff(currentMs(), limit) < 0 {
		t.Fatal("event postponed the previous deadline")
	}
	k.Send([]byte{1})
	k.flush(IKCP_FLUSH_ACKONLY)
	k.flush(flushEvent)
	if k.snd_buf.at(2).xmit != 1 {
		t.Fatal("ACK-only flush stranded unsent data")
	}
	k.parse_fastack(1, currentMs())
	send() // new data prevents early retransmission on this flush
	if k.scanValid || first.xmit != 1 {
		t.Fatal("lost pending early retry")
	}
	k.flush(flushEvent)
	if first.xmit != 2 || k.ackRetries != 1 {
		t.Fatal("skipped early retry")
	}
	first.resendts = currentMs() - 1
	k.scanAfter = first.resendts
	k.flush(flushEvent)
	if first.xmit != 3 || k.retransmits != 2 {
		t.Fatal("skipped expired RTO")
	}
	first.resendts = currentMs() - 1
	k.flush(IKCP_FLUSH_FULL)
	if first.xmit != 4 || k.retransmits != 3 {
		t.Fatal("timer skipped scan")
	}
}

func TestAdaptiveFECACKClock(t *testing.T) {
	packets := fecPackets(t, 10, 3)
	for _, tc := range []struct {
		rtt    int32
		budget int
		want   int
	}{{8, 1 << 20, 0}, {40, 1 << 20, 1}, {40, 128 << 10, 0}} {
		acks := 0
		k := NewKCP(1, func([]byte, int) { acks++ })
		k.rx_srtt = tc.rtt
		s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(tc.budget, 1350, true, true)
		for _, p := range packets[:7] {
			s.kcpInput(p)
		}
		if acks != 0 {
			t.Fatal("ACK sent before batch filled")
		}
		s.kcpInput(packets[7])
		if acks != tc.want {
			t.Fatalf("RTT %d ms, socket budget %d: %d ACKs", tc.rtt, tc.budget, acks)
		}
	}
}

func TestTransmitQueueReuse(t *testing.T) {
	// Reuse slots after several batches spill past maxBatchSize.
	checkFECBatch(t, maxBatchSize/2, 4, 1, true)
}

func TestAdaptiveTimeoutBudget(t *testing.T) {
	b := timeoutBudget{pacing: new(sendControl)}
	for _, tick := range []uint32{math.MaxUint32, 0, 1} {
		for i := range 5 {
			if (b.delay(tick, 64, 0) == 0) != (i < 4) {
				t.Fatalf("bad allowance at %d/%d", tick, i)
			}
		}
	}
	// Repeated callbacks cannot renew the allowance or move the deadline,
	// even across clock wrap. After the wait, normal batches can resume.
	b = timeoutBudget{pacing: new(sendControl)}
	start := uint32(math.MaxUint32 - 4)
	for _, tc := range []struct{ at, want uint32 }{{0, 0}, {1, 0}, {2, 8}, {9, 1}, {10, 0}, {10, 0}, {10, 1}, {11, 0}} {
		if got := b.delay(start+tc.at, 32, 40); got != tc.want {
			t.Fatalf("at %d: delay=%d, want %d", tc.at, got, tc.want)
		}
	}
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	s := &UDPSession{kcp: k}
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	const burst = 2
	if k.timeouts.pacing == nil {
		t.Fatal("missing adaptive timeout budget")
	}
	send := func() { k.Send([]byte{1}) }
	for range burst + 3 {
		send()
	}
	k.flush(flushEvent)
	for seg := range k.snd_buf.ForEach {
		seg.resendts = currentMs() - 1
	}
	// A fast retry and new data behind the expired batch must still go.
	k.snd_buf.at(burst + 2).fastack = 2
	send()
	if next := k.flush(IKCP_FLUSH_FULL); next != 1 || k.scanValid || k.retransmits != uint64(burst+1) || k.ackRetries != 1 {
		t.Fatalf("next=%d valid=%v retries=%d ack=%d", next, k.scanValid, k.retransmits, k.ackRetries)
	}
	if k.snd_buf.at(burst).xmit != 1 || k.snd_buf.at(burst+3).xmit != 1 {
		t.Fatal("wrong retry or stranded new data")
	}
	// One deferred segment is cumulatively acknowledged. Only the other
	// should time out on the next scheduling slot.
	k.parse_una(uint32(burst + 1))
	k.shrink_buf()
	k.timeouts.tick = currentMs() - 1
	k.flush(flushEvent)
	if k.retransmits != uint64(burst+2) || k.snd_buf.at(0).xmit != 2 {
		t.Fatal("lost or duplicated a deferred retry")
	}
	s.SetRateLimit(0)
	if k.timeouts.pacing != nil {
		t.Fatal("manual rate retained timeout budget")
	}
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	s.SetWindowSize(16, 32)
	if k.timeouts.pacing != nil {
		t.Fatal("manual window retained timeout budget")
	}
}

package kcp

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// Use the actual post-processing queue and a recording transport. Start
// immediately before sequence wrap so the first pair straddles it.
func interleavedPackets(t *testing.T) [][]byte {
	t.Helper()
	out := new(packetRecorder)
	k := NewKCP(1, nil)
	e := newFECEncoder(10, 3, 0)
	e.next = e.paws - 13
	s := &UDPSession{kcp: k, conn: out, fecEncoder: e, postDone: make(chan struct{}), chPostProcessing: make(chan sendRequest, 40)}
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	k.rx_srtt = 40
	for range 20 {
		k.snd_buf.Push(segment{})
	}
	for i := range 40 {
		body := bytes.Repeat([]byte{byte(i + 1)}, i+1)
		b := defaultBufferPool.Get()[:fecHeaderSizePlus2+IKCP_OVERHEAD+len(body)]
		seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: uint32(i), wnd: 128, data: body}
		copy(seg.encode(b[fecHeaderSizePlus2:]), body)
		if err := s.enqueuePostProcessing(sendRequest{buffer: b}); err != nil {
			t.Fatal(err)
		}
	}
	close(s.chPostProcessing)
	s.postProcess()
	if len(out.packets) != 52 || e.next != 39 {
		t.Fatalf("packets=%d next=%d", len(out.packets), e.next)
	}
	for i, b := range out.packets {
		packet := fecPacket(b)
		id := uint32(i/26*26 + i%2*13 + i%26/2)
		want := uint32((uint64(e.paws) - 13 + uint64(id)) % uint64(e.paws))
		if packet.seqid() != want {
			t.Fatalf("at %d: id=%d want=%d", i, packet.seqid(), want)
		}
		if i%26 < 20 {
			sn := binary.LittleEndian.Uint32(b[fecHeaderSizePlus2+IKCP_SN_OFFSET:])
			if packet.flag() != typeData || int(sn) != i/26*20+i%26 {
				t.Fatalf("reordered at %d", i)
			}
		} else if packet.flag() != typeParity {
			t.Fatalf("missing parity at %d", i)
		}
	}
	return out.packets
}

func TestInterleavedBurst(t *testing.T) {
	packets := interleavedPackets(t)
	// Every contiguous run of five or six, including parity and group boundaries.
	for _, width := range []int{5, 6} {
		for start := 0; start+width <= len(packets); start++ {
			k := NewKCP(1, func([]byte, int) {})
			k.WndSize(128, 128)
			s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
			s.EnableAdaptiveSend(128<<10, 1350, true, true)
			for i, b := range packets {
				if i < start || i >= start+width {
					s.kcpInput(b)
				}
			}
			if k.rcv_nxt != 40 {
				t.Fatalf("loss %d+%d stalled at %d", start, width, k.rcv_nxt)
			}
			s.kcpInput(packets[start]) // original arrives after repair
			var dst [40]byte
			for i := range 40 {
				if n := k.Recv(dst[:]); n != i+1 || !bytes.Equal(dst[:n], bytes.Repeat([]byte{byte(i + 1)}, i+1)) {
					t.Fatalf("loss %d+%d corrupted segment %d", start, width, i)
				}
			}
			if k.PeekSize() >= 0 {
				t.Fatal("duplicate delivery")
			}
		}
	}
}

func TestInterleavedACKBound(t *testing.T) {
	packets := interleavedPackets(t)
	for _, width := range []int{5, 7} {
		sent := 0
		k := NewKCP(1, func([]byte, int) { sent++ })
		s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
		s.EnableAdaptiveSend(128<<10, 1350, true, true)
		for _, b := range packets[:4] {
			s.kcpInput(b)
		}
		k.flush(IKCP_FLUSH_FULL)
		sent = 0
		s.kcpInput(packets[4+width])
		k.flush(flushEvent)
		if (sent == 0) != (width == 5) {
			t.Fatalf("gap=%d sent=%d", width, sent)
		}
		k.flush(IKCP_FLUSH_FULL)
		if sent != 1 {
			t.Fatal("timer did not release selective ACK")
		}
	}
	d := newFECDecoder(10, 3)
	d.ackGaps(0, 128)
	if limit, gap := d.ackGaps(13, 24); limit != 12 || gap != 6 {
		t.Fatal("unbounded ACK wait")
	}
	if limit, gap := d.ackGaps(14, 128); limit != 10 || gap != 1 {
		t.Fatal("ordinary FEC policy not restored")
	}
}

func TestInterleavedTail(t *testing.T) {
	for _, more := range []bool{false, true} {
		e := newFECEncoder(2, 1, 0)
		var pair fecPair
		for i := range 4 {
			ecc := pair.encode(e, make([]byte, 40), i == 0, more)
			if i == 2 && more {
				if ecc != nil {
					t.Fatal("parity sent too early")
				}
				ecc = pair.takePending() // intervening OOB
			}
			if i >= 2 && len(ecc) != 1 {
				t.Fatalf("with queued write=%t lost tail parity at %d", more, i)
			}
		}
		b := make([]byte, 40)
		pair.encode(e, b, false, false)
		if fecPacket(b).seqid() != 6 || pair.left != 0 || pair.pending != nil {
			t.Fatal("pair did not finish after mode switch")
		}
	}
}

func TestManualPacingDeadline(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	s := &UDPSession{kcp: k, headerSize: 28, fecEncoder: newFECEncoder(10, 3, 20)}
	s.SetWindowSize(128, 128)
	s.SetRateLimit(10000)
	for range 10 {
		k.Send(make([]byte, 1000))
	}
	k.flush(flushEvent)
	// 10 * (1000 + 24 + 28) * 1.3 bytes at 10,000 B/s, both ways.
	if floor := k.pacedRTO(); floor != 2766 {
		t.Fatalf("floor=%d", floor)
	}
	for seg := range k.snd_buf.ForEach {
		seg.resendts = currentMs() - 1
	}
	first := k.snd_buf.at(0)
	rto := first.rto
	k.snd_buf.at(2).fastack = 2
	k.flush(IKCP_FLUSH_FULL)
	if first.resendts != first.ts+2766 || first.rto != rto || first.xmit != 1 || k.ackRetries != 1 || k.retransmits != 1 || k.snd_wnd != 128 {
		t.Fatal("timeout floor changed ACK recovery, backoff or window")
	}
	// The original send time can be on the other side of clock wrap.
	first.ts = currentMs() - 3000
	first.resendts = first.ts + 2766
	k.flush(IKCP_FLUSH_FULL)
	if first.xmit != 2 || first.rto <= rto || k.retransmits != 2 {
		t.Fatal("real loss did not time out")
	}
	s.SetRateLimit(1)
	if k.pacedRTO() != IKCP_RTO_MAX {
		t.Fatal("uncapped serialization delay")
	}
	k.snd_buf.at(1).resendts = currentMs() - 1
	k.flush(IKCP_FLUSH_FULL)
	second := k.snd_buf.at(1)
	if second.resendts != second.ts+IKCP_RTO_MAX {
		t.Fatal("missing slow-rate deadline")
	}
	s.SetRateLimit(0)
	if k.manual.rate != 0 || k.scanValid || second.resendts != second.ts+second.rto {
		t.Fatal("stale deadline after disabling limit")
	}
	s.SetRateLimit(10000)
	for i := 1; i < 10; i++ {
		if !k.parse_ack(uint32(i)) {
			t.Fatal(i)
		}
	}
	if k.pacedRTO() != 0 {
		t.Fatal("selective ACKs inflated the estimate for a lone loss")
	}
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	if k.manual.rate != 0 {
		t.Fatal("automatic pacing inherited a manual rate")
	}
}

func TestAdaptiveSmallBurst(t *testing.T) {
	for _, tc := range []struct {
		kb      int
		auto    bool
		packets int
	}{{1, true, 1}, {32, true, 3}, {64, false, 7}, {64, true, 16}, {256, true, 29}} {
		s := &UDPSession{kcp: NewKCP(1, nil)}
		s.SetWindowSize(128, 512)
		s.EnableAdaptiveSend(tc.kb<<10, 1350, tc.auto, true)
		if got := s.rateLimiter.Load().Burst(); got != tc.packets*mtuLimit {
			t.Fatalf("%+v: burst=%d", tc, got)
		}
	}
}

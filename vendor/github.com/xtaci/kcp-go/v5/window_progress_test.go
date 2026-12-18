package kcp

import (
	"testing"
	"time"
)

func TestSelectiveAckWrappedRingAndSequence(t *testing.T) {
	k := NewKCP(2, nil)
	k.snd_buf = NewRingBuffer[segment](8)
	for i := 0; i < 6; i++ {
		k.snd_buf.Push(segment{})
		k.snd_buf.Pop()
	}
	k.snd_una = ^uint32(2)
	k.snd_nxt = k.snd_una
	for i := 0; i < 6; i++ {
		seg := k.newSegment(1)
		seg.sn = k.snd_nxt
		k.snd_buf.Push(seg)
		k.snd_nxt++
	}
	for _, sn := range []uint32{k.snd_una - 1, k.snd_nxt, 1, 1, k.snd_una} {
		k.parse_ack(sn)
	}
	for seg := range k.snd_buf.ForEach {
		want := seg.sn == 1 || seg.sn == k.snd_una
		if (seg.acked != 0) != want || (seg.data == nil) != want {
			t.Fatalf("ack mismatch at %d", seg.sn)
		}
	}
	if k.parse_una(0) != 3 {
		t.Fatal("cumulative ACK lost across wrap")
	}
	k.shrink_buf()
	for i := 0; i < 10; i++ {
		k.snd_buf.Push(segment{sn: k.snd_nxt})
		k.snd_nxt++
	}
	k.parse_ack(k.snd_nxt - 1)
	for seg := range k.snd_buf.ForEach {
		if (seg.acked != 0) != (seg.sn == 1 || seg.sn == k.snd_nxt-1) {
			t.Fatal("ACK after growth", seg.sn)
		}
	}
	k.parse_una(k.snd_nxt)
}

func TestReceiveGapAndFullQueueAcrossWrap(t *testing.T) {
	k := NewKCP(5, nil)
	k.rcv_nxt = ^uint32(0)
	k.rcv_wnd = 2
	put := func(sn uint32, b byte) bool { return k.parse_data(segment{sn: sn, data: []byte{b}}) }
	if put(0, 'b') || !put(0, 'x') || put(^uint32(0), 'a') || !put(0, 'z') {
		t.Fatal("gap or duplicate")
	}
	if put(2, 'd') || put(1, 'c') || k.rcv_buf.Len() != 2 || k.rcv_nxt != 1 {
		t.Fatal("queue overflow")
	}
	for _, want := range []byte("abcd") {
		var buf [1]byte
		if k.Recv(buf[:]) != 1 || buf[0] != want {
			t.Fatalf("got %q, want %q", buf, want)
		}
	}
	if k.rcv_buf.Len() != 0 || k.rcv_nxt != 3 || k.PeekSize() >= 0 {
		t.Fatal("queue did not drain")
	}
}

func TestInboundProgressOnlySuppressesIdleRotation(t *testing.T) {
	k := NewKCP(6, nil)
	s := &UDPSession{kcp: k}
	k.snd_una = 8
	k.snd_buf.Push(segment{sn: 8, xmit: 2})
	k.pendingSince = currentMs() - 10000
	k.lastInbound = k.pendingSince
	if !s.Cold() {
		t.Fatal("expected idle path")
	}
	if k.parse_data(segment{sn: 1, data: []byte("b")}) || s.Cold() {
		t.Fatal("new segment ignored")
	}
	k.lastInbound = currentMs() - 200
	if !k.parse_data(segment{sn: 1}) || !s.Cold() {
		t.Fatal("duplicate refreshed path")
	}
	if k.parse_data(segment{sn: 0, data: []byte("a")}) || s.Cold() {
		t.Fatal("in-order segment ignored")
	}
	if !k.stalled(currentMs()) {
		t.Fatal("receive progress masked stalled output")
	}
	var p [1]byte
	k.Recv(p[:])
	k.Recv(p[:])
}

func TestShortPathWithDelayedAck(t *testing.T) {
	k := NewKCP(6, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	k.Send([]byte("initial"))
	k.flush(IKCP_FLUSH_FULL)
	data := make([]byte, IKCP_OVERHEAD+1)
	seg := segment{conv: 6, cmd: IKCP_CMD_PUSH, una: 1, wnd: 100, data: []byte("r")}
	seg.encode(data)
	if k.Input(data, IKCP_PACKET_REGULAR, false) != 0 || k.minReplyMs == 0 || k.snd_buf.Len() != 0 {
		t.Fatal("piggybacked response not recorded")
	}
	k.minReplyMs = 1
	k.rx_srtt = 25
	now := currentMs() + 250
	const budget = 5 * time.Millisecond
	if !k.fitsCheckBudget(now, budget) {
		t.Fatal("idle, low-latency path skipped")
	}
	k.lastInbound = now - 1
	if k.fitsCheckBudget(now, budget) {
		t.Fatal("active reader delayed")
	}
	k.lastInbound = now - 200
	k.rx_srtt = 45
	if k.fitsCheckBudget(now, budget) {
		t.Fatal("slow path delayed")
	}
	k.rx_srtt = 25
	k.minReplyMs = 20
	if k.fitsCheckBudget(now, budget) {
		t.Fatal("first flight was slow")
	}
	k.update_ack(1)
	if k.minReplyMs != 1 || !k.fitsCheckBudget(now, budget) {
		t.Fatal("later fast ACK ignored")
	}
	k.rx_srtt = 5
	k.minReplyMs = 5
	if !k.fitsCheckBudget(now, budget) {
		t.Fatal("round trip on budget boundary skipped")
	}
	for sn := 1; sn <= 5; sn++ {
		k.snd_buf.Push(segment{sn: uint32(sn), xmit: 1})
	}
	if k.fitsCheckBudget(now, budget) {
		t.Fatal("bulk transmission delayed")
	}
	var p [1]byte
	k.Recv(p[:])
}

func TestFirstProbeSlackDoesNotExpandEligibility(t *testing.T) {
	k := NewKCP(23, nil)
	k.NoDelay(0, 30, 2, 1)
	k.snd_una = 3
	k.minReplyMs = 2
	k.rx_srtt = 1
	const limit = 30 * time.Millisecond
	const quick = 5 * time.Millisecond
	if k.shortCheckWait(200, limit) != limit || k.shortCheckWait(200, quick) != quick {
		t.Fatal("wrong first probe deadline")
	}
	k.lastWindowCheck = time.Now().Add(-time.Second)
	if k.shortCheckWait(200, limit) != quick {
		t.Fatal("extended a second probe")
	}
	k.lastWindowCheck = time.Time{}
	k.lastInbound = 199
	if k.shortCheckWait(200, limit) != quick {
		t.Fatal("slack on an active receiver")
	}
	k.lastInbound = 0
	k.rx_srtt = 40
	if k.shortCheckWait(200, limit) != 0 {
		t.Fatal("probed a slow path")
	}
	k.rx_srtt = 20
	k.minReplyMs = 16
	if k.shortCheckWait(200, limit) != 0 {
		t.Fatal("longer budget enlarged the eligible RTT")
	}
}

package kcp

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/sys/unix"
)

func TestRecvDropCounter(t *testing.T) {
	control := func(kind int32, value uint32) []byte {
		h := unix.Cmsghdr{Level: unix.SOL_SOCKET, Type: kind}
		h.SetLen(unix.CmsgLen(4))
		b := make([]byte, unix.CmsgSpace(4))
		if _, err := binary.Encode(b, binary.NativeEndian, h); err != nil {
			t.Fatal(err)
		}
		binary.NativeEndian.PutUint32(b[unix.CmsgLen(0):], value)
		return b
	}
	before := DefaultSnmp.Copy().UDPRecvDrops
	var a, b recvDropCounter
	first := control(unix.SO_RXQ_OVFL, 7)
	a.observe(first)
	a.observe(first)
	a.observe(first[:unix.CmsgLen(4)-1])
	a.observe(control(unix.SCM_RIGHTS, 72))
	a.observe(append(control(unix.SCM_RIGHTS, 19), control(unix.SO_RXQ_OVFL, 10)...))
	b.observe(first)
	if got := DefaultSnmp.Copy().UDPRecvDrops - before; got != 17 {
		t.Fatalf("two sockets reported %d drops, want 17", got)
	}
	wrap := recvDropCounter(^uint32(0) - 1)
	wrap.observe(control(unix.SO_RXQ_OVFL, 1))
	if got := DefaultSnmp.Copy().UDPRecvDrops - before; got != 20 {
		t.Fatalf("after uint32 wrap got %d drops, want 20", got)
	}
}

func TestNewReadBatchUsesDisjointPayloads(t *testing.T) {
	msgs := newReadBatch(nil)
	if len(msgs) != batchSize {
		t.Fatalf("got %d messages, want %d", len(msgs), batchSize)
	}

	for i := range msgs {
		if len(msgs[i].Buffers) != 1 {
			t.Fatalf("message %d has %d buffers, want 1", i, len(msgs[i].Buffers))
		}
		payload := msgs[i].Buffers[0]
		if len(payload) != mtuLimit || cap(payload) != mtuLimit {
			t.Fatalf("message %d payload len/cap = %d/%d, want %d/%d", i, len(payload), cap(payload), mtuLimit, mtuLimit)
		}
		payload[0] = byte(i)
	}
	for i := range msgs {
		if got := msgs[i].Buffers[0][0]; got != byte(i) {
			t.Fatalf("message %d payload was aliased, got %d", i, got)
		}
	}
}

func TestRecvDropsLoopback(t *testing.T) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadBuffer(1024); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	batch := ipv4.NewPacketConn(conn)
	if err := batch.SetControlMessage(ipv4.FlagTTL|ipv4.FlagInterface|ipv4.FlagDst, true); err != nil {
		t.Fatal(err)
	}
	msgs := newReadBatch(conn)
	if len(msgs[0].OOB) == 0 {
		t.Skip("SO_RXQ_OVFL unavailable")
	}
	sender, err := net.DialUDP("udp4", nil, conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	const burst = 64
	payload := make([]byte, 1024)
	for i := 0; i < burst; i++ {
		if _, err := sender.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	n, err := batch.ReadBatch(msgs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n == burst {
		t.Skip("kernel buffered the entire burst")
	}
	// Overflow is attached to the next successfully queued datagram.
	if _, err := sender.Write(payload[:1]); err != nil {
		t.Fatal(err)
	}
	m, err := batch.ReadBatch(msgs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if m == 0 || msgs[m-1].N != 1 || msgs[m-1].Flags&unix.MSG_CTRUNC != 0 {
		t.Fatal("missing marker datagram or truncated control messages")
	}
	var drops recvDropCounter
	marker := &msgs[m-1]
	drops.observe(marker.OOB[:marker.NN])
	if want := burst + 1 - n - m; int(drops) != want {
		t.Fatalf("SO_RXQ_OVFL = %d, want %d", drops, want)
	}
}

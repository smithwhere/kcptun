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

type scriptedReadBatch struct {
	batchConn
	calls  int
	second chan struct{}
}

func (r *scriptedReadBatch) ReadBatch(b []ipv4.Message, flags int) (int, error) {
	r.calls++
	if r.calls == 2 {
		close(r.second)
	}
	n := 1 + r.calls%len(b)
	for i := range b[:n] {
		b[i].Buffers[0][0] = byte(r.calls)
	}
	if r.calls == 23 {
		return n, net.ErrClosed
	}
	return n, nil
}

func TestListenerReadAhead(t *testing.T) {
	src := &scriptedReadBatch{second: make(chan struct{})}
	b := make([]ipv4.Message, batchSize)
	for i := range b {
		b[i].Buffers = [][]byte{{0}}
	}
	received := 0
	err := readAhead(src, b, func(m []ipv4.Message) {
		received++
		if received == 1 {
			select {
			case <-src.second:
			case <-time.After(time.Second):
				t.Error("read blocked on processing")
			}
		}
		for _, msg := range m {
			if got := int(msg.Buffers[0][0]); got != received {
				t.Errorf("batch %d read as %d", received, got)
			}
		}
	})
	if err != net.ErrClosed || received != 23 {
		t.Fatalf("batches %d err %v", received, err)
	}
}

func TestReadBatchWidth(t *testing.T) {
	width := minReadBatch
	for _, tc := range []struct{ read, want int }{
		{0, 64}, {64, 128}, {33, 128}, {128, 256}, {256, 256}, {64, 128}, {32, 64}, {1, 64}, {96, 128},
	} {
		width = nextReadBatch(tc.read, width)
		if width != tc.want {
			t.Fatalf("read %d: next batch %d want %d", tc.read, width, tc.want)
		}
	}
}

func TestReadUDPBatchBurst(t *testing.T) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	batch := ipv4.NewPacketConn(conn)
	const width = 2
	msgs := newReadBatch(conn)
	for _, tc := range []struct {
		queued, slots, want int
		owned               bool
	}{
		{1, 8, 1, true},  // short read
		{2, 8, 2, true},  // nonblocking retry gets EAGAIN
		{3, 8, 3, true},  // drain the burst tail
		{5, 8, 4, true},  // at most one extra batch
		{3, 2, 2, true},  // no spare descriptors
		{3, 8, 2, false}, // borrowed socket
	} {
		for i := range tc.queued {
			if _, err := conn.WriteToUDP([]byte{byte(i)}, conn.LocalAddr().(*net.UDPAddr)); err != nil {
				t.Fatal(err)
			}
		}
		n, err := readUDPBatch(batch, msgs[:tc.slots], width, tc.owned)
		if err != nil || n != tc.want {
			t.Fatalf("%+v: got %d packets, err %v", tc, n, err)
		}
		for i, msg := range msgs[:n] {
			if msg.N != 1 || msg.Buffers[0][0] != byte(i) {
				t.Fatalf("%+v: invalid packet at index %d", tc, i)
			}
		}
		if n < tc.queued {
			var tail [1]byte
			if _, _, err := conn.ReadFromUDP(tail[:]); err != nil || tail[0] != byte(n) {
				t.Fatalf("%+v: missing queued tail, got %v err %v", tc, tail, err)
			}
		}
	}
}

type closingBatchConn struct{ batchConn }

func (closingBatchConn) ReadBatch(b []ipv4.Message, flags int) (int, error) {
	if flags == unix.MSG_DONTWAIT {
		return -1, net.ErrClosed
	}
	return len(b), nil
}

func TestReadUDPBatchPreservesFirstRead(t *testing.T) {
	n, err := readUDPBatch(closingBatchConn{}, make([]ipv4.Message, batchSize), minReadBatch, true)
	if n != minReadBatch || err != net.ErrClosed {
		t.Fatalf("got %d packets, err %v", n, err)
	}
}

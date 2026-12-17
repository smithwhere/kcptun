package kcp

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

// Exercise concurrent senders on one real socket, including address
// demultiplexing, packet order, client pool pacing, and shutdown.
func TestAdaptiveSharedUDP(t *testing.T) {
	const peers, budget = 8, 128 << 10
	l, err := ListenWithOptions("127.0.0.1:0", nil, 10, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.SetReadBuffer(budget); err != nil {
		t.Fatal(err)
	}
	if err := l.SetWriteBuffer(budget); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	l.SetDeadline(deadline)
	setup := func(s *UDPSession) {
		s.SetDeadline(deadline)
		s.SetNoDelay(1, 10, 2, 1)
		s.SetWindowSize(128, 512)
		s.SetMtu(1350)
	}
	type pair struct{ a, b *UDPSession }
	var pairs []pair
	var pool PacingGroup
	for i := range peers {
		a, err := DialWithOptions(l.Addr().String(), nil, 10, 3)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		setup(a)
		a.EnableAdaptiveSend(budget, 1350, true, true)
		a.SharePacing(&pool)
		if _, err := a.Write([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		b, err := l.AcceptKCP()
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		setup(b)
		b.SetRateLimit(0)
		var hello [1]byte
		if _, err := io.ReadFull(b, hello[:]); err != nil || int(hello[0]) != i {
			t.Fatalf("hello %d: %v", i, err)
		}
		pairs = append(pairs, pair{a, b})
	}
	start := make(chan struct{})
	done := make(chan error, 2*peers)
	exchange := func(src, dst net.Conn, marker byte) {
		payload := make([]byte, 64<<10)
		for i := range payload {
			payload[i] = marker + byte(i*13+i/257)
		}
		<-start
		if _, err := src.Write(payload); err != nil {
			done <- err
			return
		}
		got := make([]byte, len(payload))
		_, err := io.ReadFull(dst, got)
		if err == nil && !bytes.Equal(payload, got) {
			err = fmt.Errorf("payload mismatch for marker %d", marker)
		}
		done <- err
	}
	before := DefaultSnmp.Copy()
	for i, p := range pairs {
		go exchange(p.a, p.b, byte(i))
		go exchange(p.b, p.a, byte(i+peers))
	}
	close(start)
	for range 2 * peers {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	after := DefaultSnmp.Copy()
	t.Logf("local receive drops=%d, post queue drops=%d, retries=%d", after.UDPRecvDrops-before.UDPRecvDrops, after.PostQueueDrops-before.PostQueueDrops, after.RetransSegs-before.RetransSegs)
}

package kcp

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func startPacedWait(t *testing.T, s *UDPSession) {
	t.Helper()
	s.SetRateLimit(100)
	lim := s.rateLimiter.Load().(*rate.Limiter)
	if !lim.AllowN(time.Now(), lim.Burst()) {
		t.Fatal("could not exhaust the initial burst")
	}
	s.SetWriteDelay(false)
	if _, err := s.Write(make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	// A negative balance proves the sender reserved the batch. Replenishing
	// 1024 bytes at 100 B/s would otherwise take over ten seconds.
	deadline := time.Now().Add(2 * time.Second)
	for lim.Tokens() >= 0 {
		if time.Now().After(deadline) {
			t.Fatal("sender never entered the pacing wait")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestOwnedCloseCancelsPacingAndReleasesPort(t *testing.T) {
	loop := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	sink, err := net.ListenUDP("udp4", loop)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	conn, err := net.ListenUDP("udp4", loop)
	if err != nil {
		t.Fatal(err)
	}
	local := conn.LocalAddr().(*net.UDPAddr)
	s, err := NewConn4(1, sink.LocalAddr(), nil, 10, 3, true, conn)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	defer s.Close()
	before := DefaultSnmp.Copy().PostQueueDrops
	startPacedWait(t, s)
	// Leave more than one batch behind the waiting packet.
	for range maxBatchSize + 1 {
		if err := s.SendOOB([]byte("pending")); err != nil {
			t.Fatal(err)
		}
	}

	closePacedSession(t, s)
	probe, err := net.ListenUDP("udp4", local)
	if err != nil {
		t.Fatalf("rebind after Close: %v", err)
	}
	defer probe.Close()
	if got := DefaultSnmp.Copy().PostQueueDrops - before; got != 0 {
		t.Fatalf("close counted as %d queue drops", got)
	}
	if err := s.Close(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("second Close returned %v", err)
	}
}

func closePacedSession(t *testing.T, s *UDPSession) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-timeout:
		t.Fatal("Close blocked on the rate limiter")
	}
	select {
	case <-s.postDone:
	case <-timeout:
		t.Fatal("sender did not exit after Close")
	}
	if err := s.socketWriteError.Load(); err != nil {
		t.Fatalf("spurious write error: %v", err)
	}
	if pending := len(s.chPostProcessing); pending != 0 {
		t.Fatalf("retained %d queued packets", pending)
	}
}

func TestOwnedCloseFlushesEligibleData(t *testing.T) {
	for _, limit := range []uint32{0, 1 << 20} {
		sink, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer sink.Close()
		s, err := DialWithOptions(sink.LocalAddr().String(), nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		s.SetRateLimit(limit)
		s.SetWriteDelay(true)
		payload := []byte("final packet")
		if _, err := s.Write(payload); err != nil {
			t.Fatal(err)
		}
		closePacedSession(t, s)
		sink.SetReadDeadline(time.Now().Add(2 * time.Second))
		var buf [mtuLimit]byte
		n, _, err := sink.ReadFrom(buf[:])
		if err != nil || n != IKCP_OVERHEAD+len(payload) || !bytes.Equal(buf[IKCP_OVERHEAD:n], payload) {
			t.Fatalf("rate=%d: final datagram length=%d, err=%v", limit, n, err)
		}
	}
}

type blockedPacketWriter struct {
	net.PacketConn
	entered, closed chan struct{}
	once            sync.Once
}

func (c *blockedPacketWriter) WriteTo([]byte, net.Addr) (int, error) {
	c.once.Do(func() { close(c.entered) })
	<-c.closed
	return 0, net.ErrClosed
}

func (c *blockedPacketWriter) Close() error {
	close(c.closed)
	return c.PacketConn.Close()
}

func TestOwnedCloseUnblocksStalledTransport(t *testing.T) {
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	blocked := &blockedPacketWriter{PacketConn: conn, entered: make(chan struct{}), closed: make(chan struct{})}
	s, err := NewConn4(1, conn.LocalAddr(), nil, 0, 0, true, blocked)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Write([]byte("blocked")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("write never entered transport")
	}
	closePacedSession(t, s)
}

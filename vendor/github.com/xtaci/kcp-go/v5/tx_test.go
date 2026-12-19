package kcp

import (
	"errors"
	"io"
	"net"
	"testing"

	"golang.org/x/net/ipv4"
)

type shortDatagramWriter struct {
	net.PacketConn
	calls int
}

func (c *shortDatagramWriter) WriteTo(b []byte, _ net.Addr) (int, error) {
	c.calls++
	return len(b) - 1, nil
}

func TestShortDatagramStopsTransmit(t *testing.T) {
	out := new(shortDatagramWriter)
	s := &UDPSession{conn: out, kcp: NewKCP(1, nil), chSocketWriteError: make(chan struct{})}
	msg := ipv4.Message{Buffers: [][]byte{{1, 2, 3}}}
	s.transmitQueue([]ipv4.Message{msg, msg})
	err, _ := s.socketWriteError.Load().(error)
	if out.calls != 1 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short datagram: got %d writes and %v, want one write and io.ErrShortWrite", out.calls, err)
	}
}

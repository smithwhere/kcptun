package main

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

// Like tcpraw, this adapter presents TCP endpoints to a PacketConn. It
// deliberately has no Linux UDP batch methods and needs no raw-socket grant.
type tcpAddressedConn struct{ net.PacketConn }

func (c tcpAddressedConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, a, e := c.PacketConn.ReadFrom(p)
	if e != nil {
		return n, nil, e
	}
	u := a.(*net.UDPAddr)
	return n, &net.TCPAddr{IP: u.IP, Port: u.Port, Zone: u.Zone}, nil
}
func (c tcpAddressedConn) WriteTo(p []byte, a net.Addr) (int, error) {
	u, e := net.ResolveUDPAddr("udp", a.String())
	if e != nil {
		return 0, e
	}
	return c.PacketConn.WriteTo(p, u)
}
func TestRawReplyAddress(t *testing.T) {
	l, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 10, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c, err := newRawSession(tcpAddressedConn{udp}, l.Addr().String(), nil, 10, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	deadline := time.Now().Add(3 * time.Second)
	c.SetDeadline(deadline)
	l.SetReadDeadline(deadline)
	if _, err := c.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	s, err := l.AcceptKCP()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetDeadline(deadline)
	request := make([]byte, 7)
	if _, err := io.ReadFull(s, request); err != nil || string(request) != "request" {
		t.Fatalf("request %q: %v", request, err)
	}
	want := bytes.Repeat([]byte("reply"), 1024)
	if _, err := s.Write(want); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("raw reply failed: %v", err)
	}
}

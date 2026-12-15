package kcp

import (
	"net"
	"testing"
	"time"
)

func TestPacedClosePreservesSharedListener(t *testing.T) {
	listener, err := ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	deadline := time.Now().Add(5 * time.Second)
	listener.SetReadDeadline(deadline)

	exchange := func(from, to *UDPSession, payload string) {
		t.Helper()
		if _, err := from.Write([]byte(payload)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 64)
		if n, err := to.Read(buf); err != nil || string(buf[:n]) != payload {
			t.Fatalf("received %q, %v; want %q", buf[:n], err, payload)
		}
	}
	connect := func() (*UDPSession, *UDPSession) {
		t.Helper()
		client, err := DialWithOptions(listener.Addr().String(), nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
		client.SetDeadline(deadline)
		client.SetACKNoDelay(true)
		if _, err := client.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		server, err := listener.AcceptKCP()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { server.Close() })
		server.SetDeadline(deadline)
		var buf [5]byte
		if n, err := server.Read(buf[:]); err != nil || string(buf[:n]) != "hello" {
			t.Fatalf("handshake: %q, %v", buf[:n], err)
		}
		// Deliver the initial ACK before draining the sender's rate budget.
		exchange(server, client, "ready")
		return client, server
	}

	_, paced := connect()
	client, sibling := connect()
	startPacedWait(t, paced)
	closePacedSession(t, paced)
	// The listener must still receive and send on the same UDP socket.
	exchange(client, sibling, "request")
	exchange(sibling, client, "reply")
}

func TestPacedClosePreservesBorrowedSocket(t *testing.T) {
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
	defer conn.Close()
	s, err := NewConn4(1, sink.LocalAddr(), nil, 0, 0, false, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startPacedWait(t, s)
	closePacedSession(t, s)

	// Closing a session must neither bypass the limiter nor close the
	// caller's socket. The first datagram must be the caller's own write.
	sink.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.WriteTo([]byte("owner"), sink.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	var buf [mtuLimit]byte
	if n, _, err := sink.ReadFrom(buf[:]); err != nil || string(buf[:n]) != "owner" {
		t.Fatalf("expected only the owner's datagram, got %d bytes, %v", n, err)
	}
}

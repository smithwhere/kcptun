package kcp

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// Feed a normal first segment through the listener synchronously, so the
// tests can race Close and Accept without guessing when a datagram arrives.
func queueConversation(l *Listener, addr net.Addr, conv uint32) {
	peer := NewKCP(conv, func(data []byte, size int) {
		l.packetInput(data[:size], addr)
	})
	peer.NoDelay(1, 10, 2, 1)
	peer.Send([]byte("hello"))
	peer.flush(IKCP_FLUSH_FULL)
}

func pendingPeer(t *testing.T) net.Addr {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn.LocalAddr()
}

func TestListenerCloseDiscardsPendingSessions(t *testing.T) {
	l, err := ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	addr := pendingPeer(t)
	queueConversation(l, addr, 1)
	l.sessionLock.RLock()
	pending := l.sessions[addr.String()]
	l.sessionLock.RUnlock()
	if pending == nil || len(l.chAccepts) != 1 {
		t.Fatal("missing pending conversation")
	}
	defer pending.Close()
	// Closing from a Control callback must not re-enter a held map lock.
	done := make(chan error, 1)
	go func() {
		done <- l.Control(func(net.PacketConn) error { return l.Close() })
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("listener cleanup blocked")
	}
	select {
	case <-pending.postDone:
	case <-time.After(2 * time.Second):
		t.Fatal("pending sender did not stop")
	}
	queueConversation(l, addr, 2)
	l.sessionLock.RLock()
	remaining := len(l.sessions)
	l.sessionLock.RUnlock()
	if !pending.isClosed() || remaining != 0 || len(l.chAccepts) != 0 {
		t.Fatalf("closed listener retained %d sessions, backlog=%d", remaining, len(l.chAccepts))
	}
	if s, err := l.AcceptKCP(); s != nil || err == nil {
		t.Fatalf("accepted after Close: session=%t, err=%v", s != nil, err)
	}
	if err := l.Close(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("second Close returned %v", err)
	}
}

func TestListenerClosePreservesAcceptedBorrowedSession(t *testing.T) {
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	l, err := ServeConn(nil, 0, 0, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	client, err := DialWithOptions(l.Addr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	deadline := time.Now().Add(3 * time.Second)
	l.SetReadDeadline(deadline)
	client.SetDeadline(deadline)
	if _, err := client.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	accepted, err := l.AcceptKCP()
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	accepted.SetDeadline(deadline)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// A new conversation must not replace the accepted one after Close.
	queueConversation(l, accepted.RemoteAddr(), accepted.GetConv()+1)
	if _, err := client.Write([]byte("b")); err != nil {
		t.Fatal(err)
	}
	var buf [2]byte
	if _, err := io.ReadFull(accepted, buf[:]); err != nil || string(buf[:]) != "ab" {
		t.Fatalf("accepted session received %q, %v", buf[:], err)
	}
	if _, err := accepted.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, buf[:]); err != nil || string(buf[:]) != "ok" {
		t.Fatalf("client received %q, %v", buf[:], err)
	}
}

func TestListenerCloseConcurrentAccept(t *testing.T) {
	addr := pendingPeer(t)
	for i := range 8 {
		l, err := ListenWithOptions("127.0.0.1:0", nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		published := make(chan struct{})
		accepted := make(chan *UDPSession, 1)
		// Exercise both an already queued session and registration racing Close.
		if i%2 == 0 {
			queueConversation(l, addr, uint32(i+1))
			close(published)
		} else {
			go func() {
				<-start
				queueConversation(l, addr, uint32(i+1))
				close(published)
			}()
		}
		go func() {
			<-start
			s, _ := l.AcceptKCP()
			accepted <- s
		}()
		close(start)
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		<-published
		if s := <-accepted; s != nil {
			if err := s.Close(); err != nil {
				t.Fatalf("listener took ownership of an accepted session: %v", err)
			}
		}
		l.sessionLock.RLock()
		remaining := len(l.sessions)
		l.sessionLock.RUnlock()
		if remaining != 0 || len(l.chAccepts) != 0 {
			t.Fatalf("retained %d sessions, backlog=%d", remaining, len(l.chAccepts))
		}
	}
}

func TestAcceptQueueDrops(t *testing.T) {
	// An unbuffered backlog is already full. Do not publish any session.
	l := &Listener{chAccepts: make(chan *UDPSession)}
	before := DefaultSnmp.Copy()
	queueConversation(l, pendingPeer(t), 1)
	after := DefaultSnmp.Copy()
	if after.AcceptQueueDrops != before.AcceptQueueDrops+1 || after.PostQueueDrops != before.PostQueueDrops {
		t.Fatal("accept backlog drop misclassified")
	}
}

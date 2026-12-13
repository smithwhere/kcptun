package kcp

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestDeadlineAddedToPendingOperations(t *testing.T) {
	l, err := ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	sink, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	s, err := DialWithOptions(sink.LocalAddr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// A peer that sends no ACK keeps a one-segment send window full.
	s.SetNoDelay(1, 10, 2, 1)
	s.SetWindowSize(1, 1)
	if _, err := s.Write([]byte("fill")); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 6)
	for range 2 {
		go func() { _, err := s.Read(make([]byte, 1)); done <- err }()
		go func() { _, err := s.Write([]byte("wait")); done <- err }()
		go func() { _, err := l.AcceptKCP(); done <- err }()
	}
	// The channel is initialized lazily at the blocking select. Do not
	// install the first deadline until each operation has reached it.
	timeout := time.After(3 * time.Second)
	for _, d := range []*ioDeadline{&s.rd, &s.wd, &l.rd} {
		for {
			d.mu.Lock()
			waiting := d.expired != nil
			d.mu.Unlock()
			if waiting {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("unexpected completion before deadline: %v", err)
			case <-timeout:
				t.Fatal("operation never blocked")
			case <-time.After(time.Millisecond):
			}
		}
	}
	expiry := time.Now().Add(20 * time.Millisecond)
	s.SetReadDeadline(expiry)
	s.SetWriteDeadline(expiry)
	l.SetDeadline(expiry)
	for range cap(done) {
		select {
		case err := <-done:
			var timeoutErr net.Error
			if !errors.As(err, &timeoutErr) || !timeoutErr.Timeout() || time.Now().Before(expiry) {
				t.Fatalf("expected timeout at or after deadline, got %v", err)
			}
		case <-timeout:
			t.Fatal("new deadline did not wake all pending operations")
		}
	}
}

func TestDeadlineExtensionAndReset(t *testing.T) {
	var d ioDeadline
	waiting := d.wait()
	d.set(time.Now().Add(time.Hour))
	d.set(time.Now().Add(2 * time.Hour))
	d.set(time.Time{})
	if d.wait() != waiting {
		t.Fatal("pending waiter lost during deadline change")
	}
	select {
	case <-waiting:
		t.Fatal("clearing the deadline triggered a timeout")
	default:
	}
	d.set(time.Now().Add(-time.Second))
	select {
	case <-waiting:
	default:
		t.Fatal("expired deadline did not wake a pending waiter")
	}
	d.set(time.Time{})
	select {
	case <-d.wait():
		t.Fatal("old timeout persisted after reset")
	default:
	}
}

package smux

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type watchSYN struct {
	net.Conn
	writing chan struct{}
}

func (w watchSYN) Write(b []byte) (int, error) {
	select {
	case w.writing <- struct{}{}:
	default:
	}
	return w.Conn.Write(b)
}

func TestCancelPendingAndInflightOpen(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	started := make(chan struct{}, 1)
	s, err := Client(watchSYN{a, started}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	do := func(out chan error) {
		_, err := s.OpenStreamWithCheck(func() bool { return true })
		out <- err
	}
	results := make(chan error, 2)
	go do(results)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no in-flight SYN")
	}
	go do(results)
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			if !errors.Is(err, ErrOpenCanceled) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("reset open retained")
		}
	}
	if s.NumStreams() != 0 {
		t.Fatal("retained streams")
	}
	b.SetReadDeadline(time.Now().Add(time.Second))
	var h rawHeader
	for _, cmd := range []byte{cmdSYN, cmdFIN} {
		if _, err := io.ReadFull(b, h[:]); err != nil || h.Cmd() != cmd || h.StreamID() != 3 {
			t.Fatalf("bad frame %v: %v", h, err)
		}
	}
	// A new stream should be the next SYN. No ghost SYN for stream 5.
	go func() { _, err := s.OpenStream(); results <- err }()
	if _, err := io.ReadFull(b, h[:]); err != nil || h.Cmd() != cmdSYN || h.StreamID() != 7 {
		t.Fatalf("next frame %v: %v", h, err)
	}
	if err := <-results; err != nil {
		t.Fatal(err)
	}
}

func TestSlowLiveOpenNotCanceled(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	s, err := Client(a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := make(chan struct{}, 4)
	out := make(chan error, 1)
	go func() { _, err := s.OpenStreamWithCheck(func() bool { check <- struct{}{}; return false }); out <- err }()
	select {
	case <-check:
	case <-time.After(time.Second):
		t.Fatal("missing slow check")
	}
	b.SetReadDeadline(time.Now().Add(time.Second))
	var h rawHeader
	if _, err := io.ReadFull(b, h[:]); err != nil {
		t.Fatal(err)
	}
	if err := <-out; err != nil {
		t.Fatal(err)
	}
}

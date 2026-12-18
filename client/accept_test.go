package main

import (
	"errors"
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

type scriptedListener struct {
	net.Listener
	errors []error
	conn   net.Conn
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	err := l.errors[0]
	l.errors = l.errors[1:]
	if err != nil {
		return nil, err
	}
	return l.conn, nil
}

func TestAcceptResourcePressure(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	l := &scriptedListener{conn: a}
	for range 12 {
		l.errors = append(l.errors, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", syscall.EMFILE)})
	}
	l.errors = append(l.errors, nil, syscall.ENFILE, nil, net.ErrClosed, syscall.EINVAL)
	var delays []time.Duration
	sleep := func(d time.Duration) { delays = append(delays, d) }
	for range 2 {
		if c, err := acceptWithRetry(l, sleep); err != nil || c != a {
			t.Fatalf("recovery: %v %v", c, err)
		}
	}
	if len(delays) != 13 || delays[0] != 5*time.Millisecond || delays[1] != 10*time.Millisecond || delays[11] != 500*time.Millisecond || delays[12] != delays[0] {
		t.Fatalf("backoff: %v", delays)
	}
	for _, want := range []error{net.ErrClosed, syscall.EINVAL} {
		if _, err := acceptWithRetry(l, sleep); !errors.Is(err, want) {
			t.Fatalf("permanent error %v: %v", want, err)
		}
	}
}

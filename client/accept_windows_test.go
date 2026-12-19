package main

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func TestRetryWinsockAccept(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	for _, cause := range []error{
		windows.WSAEMFILE, windows.WSAENOBUFS, windows.WSAEINTR,
		windows.WSAECONNABORTED, windows.ERROR_NOT_ENOUGH_MEMORY,
		windows.ERROR_NO_SYSTEM_RESOURCES, windows.ERROR_OUTOFMEMORY,
	} {
		wrapped := &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("AcceptEx", cause)}
		l := &scriptedListener{conn: a, errors: []error{wrapped, nil}}
		var wait time.Duration
		conn, err := acceptWithRetry(l, func(delay time.Duration) { wait += delay })
		if err != nil || conn != a || wait != 5*time.Millisecond {
			t.Errorf("%v: conn=%v, err=%v, wait=%v", cause, conn, err, wait)
		}
	}
	for _, fatal := range []error{net.ErrClosed, windows.WSAENOTSOCK, windows.WSAEINVAL, windows.WSAEACCES} {
		l := &scriptedListener{errors: []error{fatal}}
		_, err := acceptWithRetry(l, func(time.Duration) { t.Fatal("retried a permanent error", fatal) })
		if !errors.Is(err, fatal) {
			t.Errorf("lost %v: %v", fatal, err)
		}
	}
}

package main

import (
	"errors"
	"log"
	"net"
	"syscall"
	"time"
)

// Keep established tunnels alive when the OS cannot allocate a new socket.
// A permanent listener failure still goes to the supervisor. Delay is local
// to one Accept, so a successful accept resets the backoff automatically.
func acceptWithRetry(l net.Listener, sleep func(time.Duration)) (net.Conn, error) {
	for delay := 5 * time.Millisecond; ; delay = min(2*delay, 500*time.Millisecond) {
		conn, err := l.Accept()
		if err == nil || !retryAccept(err) {
			return conn, err
		}
		if delay == 5*time.Millisecond {
			log.Printf("accept: %v; backing off until resources recover", err)
		}
		sleep(delay)
	}
}

func retryAccept(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.ENOMEM) ||
		errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.ECONNABORTED) ||
		retryNativeAccept(err)
}

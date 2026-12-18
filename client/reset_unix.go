//go:build linux || darwin || freebsd

package main

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// Only called on a slow open, before Pipe owns the socket. A reset can sit
// behind unread bytes. Do not peek, consume data or treat FIN as a reset.
func callerReset(c net.Conn) bool {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	reset := false
	err = raw.Control(func(fd uintptr) {
		fds := []unix.PollFd{{Fd: int32(fd)}}
		n, err := unix.Poll(fds, 0)
		reset = err == nil && n > 0 && fds[0].Revents&unix.POLLERR != 0
	})
	return err == nil && reset
}

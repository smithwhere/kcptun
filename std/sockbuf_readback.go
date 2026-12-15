//go:build linux || darwin || freebsd || windows

package std

import (
	"fmt"
	"log"
	"net"
	"runtime"
	"syscall"
)

func reportSocketBuffers(target socketBufferTarget, requested int) int {
	var local net.Addr
	var receive, send int
	err := target.Control(func(conn net.PacketConn) error {
		udp, ok := conn.(*net.UDPConn)
		if !ok {
			// tcpraw uses multiple handles and has no single UDP socket.
			return nil
		}
		local = udp.LocalAddr()
		raw, err := udp.SyscallConn()
		if err != nil {
			return err
		}
		var sockErr error
		if err := raw.Control(func(fd uintptr) {
			receive, sockErr = syscall.GetsockoptInt(socketFD(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
			if sockErr != nil {
				sockErr = fmt.Errorf("SO_RCVBUF: %w", sockErr)
				return
			}
			send, sockErr = syscall.GetsockoptInt(socketFD(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
			if sockErr != nil {
				sockErr = fmt.Errorf("SO_SNDBUF: %w", sockErr)
			}
		}); err != nil {
			return err
		}
		return sockErr
	})
	if err != nil {
		log.Printf("warning: cannot verify UDP socket buffers (requested=%d): %v", requested, err)
		return 0
	}
	if local == nil {
		return 0
	}
	return logSocketBuffers(local, requested, receive, send)
}

func logSocketBuffers(local net.Addr, requested, receive, send int) int {
	// Linux doubles accepted values for bookkeeping. Divide the readback
	// instead of doubling the request, which can overflow on 32-bit systems.
	divisor := 1
	if runtime.GOOS == "linux" || runtime.GOOS == "android" {
		divisor = 2
	}
	log.Printf("UDP buffers local=%v requested=%d SO_RCVBUF=%d SO_SNDBUF=%d effective_rcv=%d effective_snd=%d",
		local, requested, receive, send, receive/divisor, send/divisor)
	return min(receive, send) / divisor
}

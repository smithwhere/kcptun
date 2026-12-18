package std

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// ClientSocketDefault avoids a guaranteed clamp on hosts with a 4 MiB
// ceiling. Request the larger ceiling so neither direction loses capacity.
// Keep warnings for smaller limits, asymmetric caps and explicit requests.
func ClientSocketDefault() int {
	readMax := func(path string) int {
		b, err := os.ReadFile(path)
		if err != nil {
			return DefaultClientSockBuf
		}
		n, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil || n <= 0 {
			return DefaultClientSockBuf
		}
		return n
	}
	return defaultForLimits(readMax("/proc/sys/net/core/rmem_max"), readMax("/proc/sys/net/core/wmem_max"))
}

func defaultForLimits(receive, send int) int {
	return min(DefaultClientSockBuf, max(4<<20, receive, send))
}

func reportSocketBuffers(target socketBufferTarget, requested int) {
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
			receive, sockErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
			if sockErr != nil {
				sockErr = fmt.Errorf("SO_RCVBUF: %w", sockErr)
				return
			}
			send, sockErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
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
		return
	}
	if local != nil {
		logSocketBuffers(local, requested, receive, send)
	}
}

func logSocketBuffers(local net.Addr, requested, receive, send int) {
	// Linux doubles accepted values for bookkeeping. Divide the readback
	// instead of doubling the request, which can overflow on 32-bit systems.
	log.Printf("UDP buffers local=%v requested=%d SO_RCVBUF=%d SO_SNDBUF=%d (Linux reports doubled bytes)", local, requested, receive, send)
	if receive/2 < requested {
		log.Printf("warning: UDP receive buffer capped on %v, effective=%d bytes, check net.core.rmem_max", local, receive/2)
	}
	if send/2 < requested {
		log.Printf("warning: UDP send buffer capped on %v, effective=%d bytes, check net.core.wmem_max", local, send/2)
	}
}

package std

import (
	"fmt"
	"io/fs"
	"log"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
)

func udpBufferSizes(requested int) (int, int) {
	return linuxBufferSizes(os.DirFS("/proc/sys/net/core"), requested)
}

// Access is sometimes restricted in containers. A missing or invalid limit
// in one direction must not prevent us from using the other. Linux still
// clamps the request itself, and readback below records the actual sizes.
func linuxBufferSizes(core fs.FS, requested int) (int, int) {
	// Linux doubles buffer sizes internally in a signed 32-bit field.
	requested = min(requested, math.MaxInt32/2)
	size := func(name string) int {
		data, err := fs.ReadFile(core, name)
		if err != nil {
			return requested
		}
		limit, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
		if err != nil || limit == 0 {
			return requested
		}
		return int(min(uint64(requested), limit))
	}
	return size("rmem_max"), size("wmem_max")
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
	log.Printf("UDP buffers local=%v requested=%d SO_RCVBUF=%d SO_SNDBUF=%d effective_rcv=%d effective_snd=%d",
		local, requested, receive, send, receive/2, send/2)
}

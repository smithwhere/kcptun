package std

import (
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"runtime"
	"syscall"
)

// DefaultClientSockBuf is the per-direction request for each client socket.
const DefaultClientSockBuf = 8 << 20

// ValidateSockBuf checks that the byte count fits a positive setsockopt int.
func ValidateSockBuf(n int) error {
	if n < 1 || n > math.MaxInt32 {
		return fmt.Errorf("sockbuf must be between 1 and %d bytes, got %d", math.MaxInt32, n)
	}
	return nil
}

type socketBufferTarget interface {
	SetReadBuffer(int) error
	SetWriteBuffer(int) error
	Control(func(net.PacketConn) error) error
}

// ConfigureSocketBuffers sets both buffers on a KCP dialer or listener.
// Read current limits for each new UDP socket. A target can also wrap
// tcpraw, for which changing the UDP request would be inappropriate.
func ConfigureSocketBuffers(target socketBufferTarget, requested int) error {
	if err := ValidateSockBuf(requested); err != nil {
		return err
	}
	// Control and the setters can take the same KCP lock. Only inspect
	// the connection type in the callback, then release it before doing I/O.
	var udp bool
	err := target.Control(func(conn net.PacketConn) error {
		_, udp = conn.(*net.UDPConn)
		return nil
	})
	read, write := requested, requested
	if err == nil && udp {
		read, write = udpBufferSizes(requested)
	}
	readErr := setSocketBuffer("SetReadBuffer", target.SetReadBuffer, read, udp)
	writeErr := setSocketBuffer("SetWriteBuffer", target.SetWriteBuffer, write, udp)
	if readErr != nil || writeErr != nil {
		return errors.Join(readErr, writeErr)
	}
	reportSocketBuffers(target, requested)
	return nil
}

func noBufferSpace(err error) bool {
	const wsaENOBUFS = syscall.Errno(10055) // Winsock's native error number
	if runtime.GOOS == "windows" {
		return errors.Is(err, wsaENOBUFS)
	}
	return errors.Is(err, syscall.ENOBUFS)
}

// Some kernels reject a request instead of clamping it, or account for
// extra overhead. Back off independently on ENOBUFS. Stop before reducing
// a large UDP request to a tiny buffer. Retain the old retry for tcpraw.
func setSocketBuffer(name string, set func(int) error, requested int, udp bool) error {
	const legacyFallback = 4 << 20
	const minRetry = 64 << 10
	size := requested
	err := set(size)
	for noBufferSpace(err) {
		switch {
		case udp && size > minRetry:
			size = max(size/2, minRetry)
		case !udp && size > legacyFallback:
			size = legacyFallback
		default:
			log.Printf("warning: %s requested=%d, retaining existing buffer: %v", name, requested, err)
			return nil
		}
		err = set(size)
	}
	if err != nil {
		return fmt.Errorf("%s(%d): %w", name, size, err)
	}
	if size != requested {
		prefix := ""
		if !udp {
			prefix = "warning: "
		}
		log.Printf("%s%s requested=%d, accepted fallback=%d bytes", prefix, name, requested, size)
	}
	return nil
}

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
// A kernel cap is advisory, since a smaller buffer still permits traffic.
func ConfigureSocketBuffers(target socketBufferTarget, requested int) error {
	if err := ValidateSockBuf(requested); err != nil {
		return err
	}
	var errs []error
	if err := setSocketBuffer("SetReadBuffer", target.SetReadBuffer, requested); err != nil {
		errs = append(errs, err)
	}
	if err := setSocketBuffer("SetWriteBuffer", target.SetWriteBuffer, requested); err != nil {
		errs = append(errs, err)
	}
	if len(errs) != 0 {
		return errors.Join(errs...)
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

// Some kernels reject large buffers instead of clamping them. Try the old
// client default before retaining the OS buffer for the affected direction.
func setSocketBuffer(name string, set func(int) error, requested int) error {
	const fallback = 4 << 20
	size := requested
	err := set(size)
	if size > fallback && noBufferSpace(err) {
		size = fallback
		err = set(size)
		if err == nil {
			log.Printf("warning: %s requested=%d, accepted fallback=%d bytes", name, requested, size)
		}
	}
	if noBufferSpace(err) {
		log.Printf("warning: %s requested=%d, retaining existing buffer: %v", name, requested, err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s(%d): %w", name, size, err)
	}
	return nil
}

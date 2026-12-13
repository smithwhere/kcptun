package std

import (
	"errors"
	"fmt"
	"math"
	"net"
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
	if err := target.SetReadBuffer(requested); err != nil {
		errs = append(errs, fmt.Errorf("SetReadBuffer(%d): %w", requested, err))
	}
	if err := target.SetWriteBuffer(requested); err != nil {
		errs = append(errs, fmt.Errorf("SetWriteBuffer(%d): %w", requested, err))
	}
	if len(errs) != 0 {
		return errors.Join(errs...)
	}
	reportSocketBuffers(target, requested)
	return nil
}

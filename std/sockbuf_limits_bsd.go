//go:build darwin || freebsd

package std

import (
	"encoding/binary"

	"golang.org/x/sys/unix"
)

// Darwin and FreeBSD expose a shared ceiling as a uint32 or an unsigned
// long, respectively. The usable payload can be smaller due to overhead.
func udpBufferSizes(requested int) (int, int) {
	raw, err := unix.SysctlRaw("kern.ipc.maxsockbuf")
	if err == nil {
		var limit uint64
		switch len(raw) {
		case 4:
			limit = uint64(binary.NativeEndian.Uint32(raw))
		case 8:
			limit = binary.NativeEndian.Uint64(raw)
		}
		if limit > 0 && limit < uint64(requested) {
			requested = int(limit)
		}
	}
	return requested, requested
}

type socketFD = int

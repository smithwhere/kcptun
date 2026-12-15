package std

import (
	"io/fs"
	"math"
	"os"
	"strconv"
	"strings"
)

func udpBufferSizes(requested int) (int, int) {
	return linuxBufferSizes(os.DirFS("/proc/sys/net/core"), requested)
}

// Access is sometimes restricted in containers. A missing or invalid limit
// in one direction must not prevent us from using the other. Linux still
// clamps the request itself, and socket readback records the actual sizes.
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

type socketFD = int

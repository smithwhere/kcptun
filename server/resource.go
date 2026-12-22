package main

import (
	"log"
	"strconv"

	"github.com/smithwhere/kcptun/std"
)

const listenerSocketWarningBytes = 256 << 20

// warnListenerSocketBudget reports the aggregate UDP socket-buffer request
// before a port range is opened. It is intentionally advisory. Reducing a
// caller's requested buffer or collapsing listeners would change burst
// handling and the port-range contract, so the transport keeps the supplied
// values unchanged.
func warnListenerSocketBudget(mp *std.MultiPort, sockbuf int) {
	if mp == nil || mp.MaxPort < mp.MinPort || sockbuf <= 0 {
		return
	}
	ports := mp.MaxPort - mp.MinPort + 1
	requested := ports * 2 * uint64(sockbuf)
	if ports <= 1 || requested < listenerSocketWarningBytes {
		return
	}
	// Linux commonly reports SO_* values doubled. This is an accounting
	// estimate, not a promise that the kernel will allocate it eagerly.
	linuxAccounting := requested * 2
	log.Printf("warning: listen range %s:%d-%d opens %d UDP sockets; sockbuf requests about %s across both directions (%s Linux socket accounting estimate)",
		mp.Host, mp.MinPort, mp.MaxPort, ports, formatBytes(requested), formatBytes(linuxAccounting))
	log.Printf("warning: verify available UDP memory and effective buffers in the startup log before serving sustained traffic")
}

func formatBytes(n uint64) string {
	const mib = uint64(1 << 20)
	if n%mib == 0 {
		return strconv.FormatUint(n/mib, 10) + " MiB"
	}
	return strconv.FormatUint(n, 10) + " bytes"
}

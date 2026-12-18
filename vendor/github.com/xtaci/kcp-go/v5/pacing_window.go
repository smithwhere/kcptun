package kcp

// Bound the amount passed to the asynchronous wire limiter. Using the full
// configured window on a slow path can start a second copy of a packet while
// its first copy is still waiting for credit. Never enlarge the user's window.
type pacingWindow struct {
	rate, baseRTT, limit, timeout uint32
}

func (k *KCP) updatePacing() {
	p := &k.pacing
	if p.rate == 0 {
		return
	}
	// Keep queueing delay out of the bandwidth-delay product. Allow one
	// update interval for peer ACKs, with a conservative startup estimate.
	rtt := p.baseRTT
	if rtt == 0 {
		rtt = 40
	}
	slack := min(k.interval, 30)
	packet := uint64(k.mtu) * 1000
	budget := uint64(p.rate) * uint64(rtt+slack)
	p.limit = uint32(min(uint64(k.snd_wnd), max(uint64(2), (budget+packet-1)/packet)))
	// Account for serialization of data and returning ACKs at both ends.
	// The wire limiter still charges all parity, headers and duplicates.
	drain := (uint64(p.limit)*packet + uint64(p.rate) - 1) / uint64(p.rate)
	p.timeout = uint32(min(uint64(IKCP_RTO_MAX), uint64(rtt+slack)+2*drain))
}

func (k *KCP) sendWindow() uint32 {
	if k.pacing.rate == 0 {
		return k.snd_wnd
	}
	return min(k.snd_wnd, k.pacing.limit)
}

// Allow a short interval for reordering on non-local paths. A real timeout
// always takes precedence, including when fast resends have been disabled.
func (k *KCP) reorderGrace() uint32 {
	// On a non-FEC connection a gap has no parity repair opportunity.
	if !k.fecEnabled || k.rx_srtt < 8 {
		return 0
	}
	return min(uint32(k.rx_srtt)/3, 12)
}

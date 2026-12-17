package kcp

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Publish the charging policy together with its limiter. Switching a live
// session to a manual rate must restore exact byte accounting in one step.
type sendPacer struct {
	*rate.Limiter
	minCharge     int
	packetFloor   int          // minimum pacing cost per UDP datagram on small FEC sockets
	partialCredit bool         // retain unused space in a partial batch at 128–255 KiB
	shared        *sharedPacer // shared burst cap for a small listener or client pool
}

func (p *sendPacer) cost(n int) int { return max(n, p.minCharge) }

// After a late wakeup, a small socket can receive two back-to-back
// batches: one already reserved and another paid for by the elapsed
// time. Keep credit for small writes but not for a second full burst.
// Only the post-processing worker consumes the per-session bucket.
func (p *sendPacer) trimBurst(now time.Time, charge int) {
	keep := 0
	if p.minCharge == 0 {
		if p.packetFloor == 0 {
			return
		}
		full := p.Burst()
		keep = full / 2
		if charge < keep {
			return
		}
		if p.partialCredit {
			// Bound this batch plus the remaining credit to 1.5 buckets.
			// Keep the stricter half-bucket cap on smaller sockets.
			keep += full - charge
		}
	}
	if excess := int(p.TokensAt(now)) - keep; excess > 0 {
		p.AllowN(now, excess)
	}
}

// PacingGroup limits simultaneous bursts across automatic sessions on
// one listener or in one multi-connection client. The first eligible session
// sets the common peak. Each session keeps its own feedback and reservations.
type PacingGroup struct {
	once    sync.Once
	limiter sharedPacer
}

type sharedPacer struct {
	*rate.Limiter
	turn chan struct{}
}

func (g *PacingGroup) peak(speed uint32, burst int) *sharedPacer {
	g.once.Do(func() {
		g.limiter.Limiter = rate.NewLimiter(rate.Limit(speed), burst)
		g.limiter.turn = make(chan struct{}, 1)
	})
	return &g.limiter
}

// SharePacing joins a client pool after the socket's budget has been read.
// Keep unlimited, explicit and tiny-socket settings independent.
func (s *UDPSession) SharePacing(g *PacingGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.adaptive
	if g == nil || a == nil || a.pacer == nil || a.maxWindow == 0 || a.probeLimit == 0 {
		return
	}
	p := *s.rateLimiter.Load()
	p.shared = g.peak(a.probeLimit, p.Burst())
	s.rateLimiter.Store(&p)
}

// manualPacing estimates serialization time for unacknowledged data.
// The post-processing worker charges the actual datagrams independently.
type manualPacing struct {
	rate         uint32
	overhead     int
	data, parity int
	remaining    int // slots from the extended flight, excluding later writes
	recheck      int // revisit extended deadlines when the flight halves
	pending      int // latest extension including refills
	limiter      *rate.Limiter
	queue        <-chan sendRequest
}

// A new pacing policy invalidates deadlines extended under the old policy.
func (k *KCP) clearPacingDeadlines() {
	for seg := range k.snd_buf.ForEach {
		seg.trimmed = false
		if seg.acked == 0 && seg.xmit != 0 && _itimediff(seg.resendts, seg.ts+seg.rto) > 0 {
			seg.resendts = seg.ts + seg.rto
			k.scanValid = false
		}
	}
}

func (k *KCP) setManualPacing(p manualPacing) {
	if k.manual.rate != 0 {
		k.clearPacingDeadlines()
	}
	k.manual = p
}

// KCP timestamps precede the rate limiter. Budget for the occupied
// flight and a similarly paced return path, plus one ACK interval.
// Anchor the deadline to the original send even if more data arrives.
func (k *KCP) pacedRTO() uint32 {
	count, bytes := k.pacedFlightSize(k.snd_buf.Len())
	// A lone gap has no competing flight. Keep its normal loss timer.
	if count < 2 || k.manual.rate == 0 {
		return 0
	}
	return k.manual.delay(bytes, k.interval)
}

func (k *KCP) pacedFlightSize(n int) (int, uint64) {
	var bytes uint64
	count := 0
	for i := range n {
		seg := k.snd_buf.at(i)
		if seg.acked == 0 {
			count++
			bytes += uint64(len(seg.data) + IKCP_OVERHEAD + k.manual.overhead)
		}
	}
	return count, bytes
}

func (p manualPacing) delay(bytes uint64, interval uint32) uint32 {
	if p.parity != 0 {
		bytes += bytes * uint64(p.parity) / uint64(p.data)
	}
	ms := (2000*bytes + uint64(p.rate) - 1) / uint64(p.rate)
	return uint32(min(uint64(IKCP_RTO_MAX), ms+min(ms, uint64(interval))))
}

// A paced FEC sender can still have a codeword queued when its first
// timer expires. Sample the current RTO without moving the time origin.
// Keep the allowance bounded even if the rate or measured RTT is extreme.
func (k *KCP) pacedRepairWait(flight int) uint32 {
	p := &k.manual
	if p.parity == 0 || flight < p.data || k.rx_srtt <= 8 {
		return 0
	}
	group := p.delay(uint64(p.data)*uint64(k.mtu), k.interval) / 2
	return min(50, uint32(k.rx_srtt)/4, group)
}

// The initial RTT variance is half the first sample, even when several
// ACKs for the same burst arrive together. Use the observed spread above
// the minimum to bound it, and always allow two ACK ticks for reordering.
func (k *KCP) burstTailWait(n int, bytes uint64, drain uint32) uint32 {
	p := &k.manual
	if n > 2 || p.parity != 0 || p.limiter == nil || p.queue == nil || len(p.queue) != 0 || k.rmt_wnd == 0 {
		return drain
	}
	jitter := k.rx_rttvar
	if k.minRTT >= 0 {
		jitter = min(jitter, k.rx_srtt-k.minRTT)
	}
	grace := max(k.rx_minrto, 2*k.interval, uint32(max(0, jitter)))
	// Credit is only a hint. Allow for both the tail and its retry,
	// plus queued refills and any batch still being charged.
	// Only the sending worker reserves or spends tokens.
	credit := 2*bytes + uint64(k.snd_buf.Len()-n+k.snd_queue.Len())*mtuLimit
	if grace < drain && p.limiter.Tokens() >= float64(credit) {
		return grace
	}
	return drain
}

// Before the first ACK a long reverse path is indistinguishable from
// tail loss. On a slow, burst-funded startup let at most two probes use
// the base timeout. Keep the rest of the window on its paced deadline.
func (k *KCP) probeInitialTail(n int) {
	p := &k.manual
	// Leave congestion-controlled windows to normal loss handling and
	// keep speculative retries to at most one eighth of the flight.
	if p.parity != 0 || p.remaining != 0 || p.limiter == nil || n < 16 ||
		k.nocwnd == 0 || k.rmt_wnd < uint32(n) ||
		k.snd_una != 0 || k.retransmits != 0 || k.minRTT >= 0 || k.rx_srtt != 0 {
		return
	}
	// Require a compact batch with substantial data in both tail
	// packets. Tiny messages need no speculative retransmission.
	a, b := k.snd_buf.at(n-2), k.snd_buf.at(n-1)
	if a.xmit != 1 || b.xmit != 1 || a.acked != 0 || b.acked != 0 ||
		min(len(a.data), len(b.data)) < max(1, int(k.mss)/2) ||
		b.ts-k.snd_buf.at(n-3).ts > k.interval || b.ts-k.snd_buf.at(0).ts > k.rx_rto/4 {
		return
	}
	bytes := uint64(len(a.data) + len(b.data) + 2*(IKCP_OVERHEAD+p.overhead))
	if p.delay(bytes, k.interval) > k.rx_rto && k.burstTailWait(2, bytes, k.rx_rto) < k.rx_rto {
		a.trimmed, b.trimmed = true, true
	}
}

// A cumulative ACK can expose a pair before the base timeout. If
// both first sends still have the full reordering allowance left,
// refilling the window must not defer that timeout.
func (k *KCP) keepPairTimeout() {
	a, b := k.snd_buf.at(0), k.snd_buf.at(1)
	if a.xmit != 1 || b.xmit != 1 || a.acked != 0 || b.acked != 0 {
		return
	}
	_, bytes := k.pacedFlightSize(2)
	delay := k.manual.delay(bytes, k.interval)
	if delay <= max(a.rto, b.rto) {
		return
	}
	wait := k.burstTailWait(2, bytes, delay)
	until := currentMs() + wait
	if wait < delay && _itimediff(a.resendts, until) >= 0 && _itimediff(b.resendts, until) >= 0 {
		a.trimmed, b.trimmed = true, true
	}
}

// A cumulative ACK may leave several tail losses on a much larger
// flight's deadline. Recompute only after at least half the slots retire,
// so a sequence of single ACKs takes linear work as the flight drains.
func (k *KCP) trimPacedTail(retired int) {
	p := &k.manual
	p.remaining = max(0, p.remaining-retired)
	p.pending = max(0, p.pending-retired)
	if p.remaining == 0 {
		// A later write may itself have timed out before this ACK.
		// Switch batches only when the original one has drained.
		p.remaining, p.recheck = p.pending, p.pending
	}
	n := p.remaining
	// Three slots halve to one. Check for burst credit on the final
	// pair as well, even when the receiver splits its cumulative ACK.
	pair := n == 2 && p.parity == 0 && p.limiter != nil
	if n == 0 || n > p.recheck && !pair {
		return
	}
	p.recheck = n / 2
	_, bytes := k.pacedFlightSize(n)
	now := currentMs()
	roundTrip := p.delay(bytes, k.interval)
	// A fresh cumulative ACK has already traversed the return path.
	// Without parity to wait for, allow one outbound drain and an ACK tick.
	ms := (1000*bytes + uint64(p.rate) - 1) / uint64(p.rate)
	drain := uint32(min(uint64(IKCP_RTO_MAX), ms+uint64(k.interval)))
	drain = k.burstTailWait(n, bytes, drain)
	for i := range n {
		seg := k.snd_buf.at(i)
		if seg.acked != 0 || seg.xmit == 0 || _itimediff(seg.resendts, seg.ts+seg.rto) <= 0 {
			continue
		}
		wait := drain
		if p.parity != 0 || seg.xmit > 1 {
			wait = max(seg.rto, roundTrip)
			// At a sustained rate the first RTT can be much shorter
			// than the current one. Keep one measured RTT for repair.
			if p.parity != 0 && k.snd_buf.Len() > n && k.rx_srtt > 0 {
				wait = max(wait, uint32(k.rx_srtt))
			}
		}
		if deadline := now + wait; _itimediff(seg.resendts, deadline) > 0 {
			seg.resendts = deadline
			seg.trimmed = true
			k.scanValid = false
		}
	}
}

// timeoutBudget is local to one automatically paced window. A delayed
// batch of ACKs can make the entire flight appear to expire at once.
type timeoutBudget struct {
	pacing    *sendControl // nil unless both rate and window are automatic
	tick      uint32
	used      int
	wait      uint32
	remaining int // slots until cumulative ACKs retire the probed flight
	probes    int
	plainLeft int    // previous cumulative-ACK position in a staggered plain flight
	plainEnd  uint32 // absolute bound on the slower retry cadence
	plainNext uint32 // next batch when no ACKs arrive
}

// A delayed return path can queue multiple windows of ACKs. After the
// probes, space the first retry batches and pause for one more slot when
// cumulative ACKs advance. The end is fixed at probe start, even if the
// window refills or a single ACK trickles in on every tick.
const plainRetrySlot = 16

func (b *timeoutBudget) plainDelay(now uint32) uint32 {
	if b.remaining < 4 || _itimediff(now, b.plainEnd) >= 0 {
		b.plainLeft = 0
		return 0
	}
	if b.remaining < b.plainLeft {
		b.plainLeft = b.remaining
		b.plainNext = now + plainRetrySlot
	}
	if _itimediff(b.plainNext, now) > 0 {
		return min(b.plainNext-now, b.plainEnd-now)
	}
	return 0
}

func (k *KCP) resetTimeoutBudget() {
	if k.timeouts.pacing != nil {
		k.clearPacingDeadlines()
		k.timeouts = timeoutBudget{}
	}
}

// KCP timestamps a segment before it reaches the UDP pacer. A busy
// bidirectional flight can queue behind data on both legs, even on a clean
// link. Give the first transmission a bounded serialization allowance,
// without stretching fast retries, repeated timeouts, or a lone packet.
func (k *KCP) initialRTO(flight int) uint32 {
	a := k.timeouts.pacing
	if a == nil || flight < 2 || k.rx_srtt <= 8 || a.speed == 0 {
		return k.rx_rto
	}
	rtt := uint32(k.rx_srtt)
	// Repair and serialization can overlap. A temporary rate cut must
	// not remove the repair allowance just as the path starts losing data.
	deadline := k.rx_rto
	paired := a.probeLimit > 0 && k.interleavedFEC()
	if (a.unlimited || paired) && a.dataShards > 0 && flight >= 2*a.dataShards && k.interval <= IKCP_INTERVAL {
		deadline = max(deadline, min(IKCP_RTO_MAX, rtt+k.interval+k.repairAllowance()))
		// A moderate duplex flight can span an entire ACK round.
		// Cover a delayed round plus one repair, only on first send.
		if a.uncappedFEC(k) && flight < 8*a.dataShards && k.rmt_wnd != 0 {
			deadline = max(deadline, min(IKCP_RTO_MAX, rtt+min(rtt, 48)+k.repairAllowance()))
		}
	}
	if a.limit() == rate.Inf {
		return deadline
	}
	speed := uint64(a.speed)
	ms := (2000*uint64(flight)*a.wireBytes + speed - 1) / speed
	// Flight size is an upper bound, since some segments can already be
	// on the wire. Cap the allowance at one RTT and at 50 ms.
	slack := uint32(min(ms, uint64(rtt), 50))
	// The interval may have changed since the last RTT sample.
	base := min(k.rx_rto, rtt+k.interval)
	return max(deadline, min(IKCP_RTO_MAX, base+slack))
}

// The RTT can grow while a flight waits behind a slower link. Recheck
// the latest RTO at expiry, bounded by the original send time and RTO.
// A second check can never move the cap. Fast retries bypass this path.
func (k *KCP) flightRTO(seg *segment, flight int) uint32 {
	a := k.timeouts.pacing
	if seg.xmit != 1 || a == nil || k.rmt_wnd == 0 || k.rx_srtt <= 8 {
		return 0
	}
	if a.uncappedFEC(k) && flight >= 2*a.dataShards {
		return min(k.rx_rto, seg.rto+min(seg.rto, 100))
	}
	// An ACK batch can miss the first expiry by a scheduling tick.
	// Bound the wait from the original send, even across timer scans.
	if flight >= 16 && (a.uncappedPlain(k) || a.probeLimit > 0 && k.fecAckLimit > 0) {
		rtt := uint32(k.rx_srtt)
		return min(IKCP_RTO_MAX, seg.rto+16, rtt+min(rtt/2, 16)+min(k.interval, 10))
	}
	return 0
}

// Return zero to send now or the time until a deferred retry in milliseconds.
func (b *timeoutBudget) delay(now uint32, flight int, srtt int32) uint32 {
	if b.pacing == nil {
		return 0
	}
	// Keep a long probe alive across the normal 30 ms budget reset.
	// A late callback must be able to drain the deferred batch.
	const shortWait = 12
	elapsed := now - b.tick
	// Never rearm the staggered plain probes for the same flight.
	plain := b.probes == 1 && b.pacing.dataShards == 0
	if b.used == 0 || (b.remaining == 0 || b.wait == 0 && !plain) && elapsed >= max(IKCP_RTO_NDL, 2*b.wait) {
		// Retry up to two segments immediately. With enough FEC groups
		// outstanding, allow their replies up to one RTT before treating
		// the rest as lost. Fast retries never enter this budget.
		b.tick, b.used, b.probes = now, 1, 2
		b.remaining = 0
		b.wait = min(shortWait, uint32(max(0, srtt))/4)
		// Without parity a delayed cumulative ACK can expire a whole
		// batch. On a large, healthy flight, stagger the two probes
		// so each gets up to one RTT to bring back an ACK. Keep the
		// shorter retry schedule during loss or rate recovery.
		if b.pacing.unlimited && b.pacing.dataShards == 0 && flight >= 32 && srtt > 8 {
			b.wait = min(24, uint32(srtt)/2)
			a := b.pacing
			if flight >= 64 && (!a.hadLoss || a.plainHold) && !a.queueDrop && a.speed == a.baseRate {
				b.probes = 1
				b.wait = 2 * min(32, uint32(srtt))
				b.plainLeft = flight
				b.plainNext = now + b.wait
				// Up to eight more RTTs, capped at twelve retry slots.
				b.plainEnd = b.plainNext + min(12*plainRetrySlot, 4*b.wait)
			}
			b.remaining = flight
		}
		groups := 4
		if b.pacing.unlimited {
			groups = 2
		}
		if b.pacing.dataShards > 0 && flight >= groups*b.pacing.dataShards && srtt > 8 {
			b.wait = min(48, uint32(srtt))
			b.remaining = flight
			// A large flight can be queued behind the same stalled
			// return path. Send a single probe before draining it.
			if flight >= 8*b.pacing.dataShards && b.wait > shortWait {
				b.probes = 1
				// The probe or its ACK can share the original outage.
				// On a large socket reserve a second bounded round for
				// one more probe before draining a whole expired window.
				if b.pacing.unlimited {
					b.wait *= 2
				}
			}
		}
		return 0
	}
	// A delayed ACK train can still be arriving as the last few batches
	// retire. For staggered probes keep the wait down to one gap batch.
	if b.remaining > 0 && b.pacing.dataShards == 0 && b.remaining < 32 && (b.probes == 2 || b.remaining < 4) {
		b.wait = min(b.wait, shortWait, uint32(max(0, srtt))/4)
		if b.remaining == 1 {
			b.wait = 0
		}
	} else if b.wait > shortWait && flight < 2*b.pacing.dataShards {
		b.wait, b.probes = shortWait, 2
	}
	if elapsed < b.wait {
		if b.probes == 1 && b.pacing.unlimited && b.used == 1 {
			if elapsed < b.wait/2 {
				return b.wait/2 - elapsed
			}
			b.used++
			return 0
		}
		if b.used >= b.probes {
			return b.wait - elapsed
		}
		b.used++
		return 0
	}
	if b.plainLeft > 0 {
		if delay := b.plainDelay(now); delay != 0 {
			return delay
		}
	}
	if elapsed != 0 {
		b.tick, b.used, b.wait = now, 0, 0
	}
	// Spread the drain of a large flight over up to 32 slots.
	// A late wakeup must not release the entire window again.
	slots := 16
	if b.remaining > 0 && (b.pacing.dataShards > 0 || b.probes == 1) {
		slots = 32
	}
	limit := max(2, (flight+slots-1)/slots)
	if b.used >= limit {
		return 1
	}
	b.used++
	if b.plainLeft > 0 && b.used == limit {
		// Subsequent segments see the full delay immediately instead
		// of asking the scheduler to scan the window again in 1 ms.
		b.plainNext = now + plainRetrySlot
	}
	return 0
}

// sendControl belongs to one session and is protected by UDPSession.mu.
// A listener shares its socket with many peers. Never treat socket-wide
// overflow counts or process-wide SNMP counters as loss for one peer.
type sendControl struct {
	next            time.Time
	una             uint32
	retransmits     uint64
	ackRetries      uint64
	queueDrop       bool
	maxWindow       uint32        // role limit, zero for a fixed send window
	longWindow      uint32        // extra headroom on busy, high RTT paths
	baseWindow      uint32        // socket-sized starting window
	wireBytes       uint64        // full MTU plus the average cost of parity
	pacer           *rate.Limiter // nil when the user selected a rate (including zero)
	speed, baseRate uint32
	probeLimit      uint32 // zero for sockets outside the bounded probe range
	smallFEC        bool   // automatic FEC with a 64 to <128 KiB socket budget
	bulkProbe       bool   // temporary rate increase after a clean busy window
	unlimited       bool
	hadLoss         bool
	plainHold       bool // one timed-out short write without a rate or window cut
	dataShards      int
	parityShards    int
	lastRetry       uint32
	retryRun        int
	burstTicks      int
	singleGaps      uint8 // distinct leading one-segment gaps, saturated at three
	gapTicks        uint8 // expire reverse-path evidence after clean or idle samples
	tailBytes       int   // application bytes since the last early parity
	tailTicks       int   // coalesce in-order ACKs while short writes close groups
	promptACKs      int   // in-order ACKs after a slow repair, capped at one codeword
	pairProbe       bool  // clean ACK progress after earlier isolated retries
}

// A run of ACK-driven retries spanning the parity budget suggests burst
// loss. Ignore timer batches and isolated retries. Bound the preference
// by feedback periods, including idle ones.
func (a *sendControl) noteRetry(sn uint32) {
	if a.parityShards == 0 {
		return
	}
	if sn != a.lastRetry+1 {
		a.retryRun = 0
	}
	a.lastRetry = sn
	a.retryRun++
	if a.retryRun >= max(2, a.parityShards) {
		// Repeated bursts outweigh the short-write preference.
		if a.burstTicks > 0 {
			a.tailTicks = 0
		}
		a.burstTicks = 16
	}
}

// Observe each new gap only once. Inbound gaps first influence spaced
// writes, then dense traffic. Repeated bursts on the sending path win.
func (a *sendControl) noteGap(width uint32) {
	switch {
	case width >= uint32(max(3, a.parityShards)):
		a.burstTicks = max(a.burstTicks, 4)
		a.singleGaps, a.gapTicks, a.tailTicks = 0, 0, 0
	case width == 1:
		a.singleGaps = min(3, a.singleGaps+1)
		a.gapTicks = 8
	}
}

func (a *sendControl) preferPair(k *KCP) bool {
	if a.retryRun >= 2 || a.burstTicks > 0 {
		return true
	}
	if a.singleGaps >= 2 {
		return false
	}
	return k.ackRetries < 2 || a.pairProbe && !a.queueDrop && k.retransmits == a.retransmits
}

// A dense write can stop midway through an interleaved pair. After repeated
// isolated gaps, finish one codeword at a time so at most one tail is left
// unprotected. Evidence of a burst in either direction still wins.
func (a *sendControl) singleGroup() bool {
	return a.singleGaps >= 3 && a.retryRun < 2 && a.burstTicks == 0
}

// Incidental flushes on a busy clean flow need not each emit an ACK.
// Stop batching on queue pressure, retries or the first observed gap.
func (a *sendControl) coalesceClean(k *KCP) bool {
	return a.singleGaps == 0 && a.burstTicks == 0 && a.retryRun == 0 &&
		!a.queueDrop && !a.hadLoss && a.speed == a.baseRate && k.retransmits == a.retransmits
}

const minAutoRate = 1 << 20

// EnableAdaptiveSend runs after socket and KCP setup. budget is the smaller
// local socket buffer in bytes. Return the initial window and bytes/second
// (zero denotes an unlimited healthy rate). No timers or workers are added.
func (s *UDPSession) EnableAdaptiveSend(budget, mtu int, window, pacing bool) (uint32, uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.kcp
	if budget <= 0 || mtu <= 0 || mtu > mtuLimit || (!window && !pacing) {
		return k.snd_wnd, 0
	}
	a := &sendControl{
		next: time.Now().Add(100 * time.Millisecond), una: k.snd_una,
		retransmits: k.retransmits, ackRetries: k.ackRetries,
	}
	s.adaptive = a
	k.ackBatch = 0
	k.resetTimeoutBudget()
	if window && pacing {
		k.timeouts.pacing = a
	}
	if window {
		// Leave room for kernel accounting, parity and control traffic.
		a.maxWindow = k.snd_wnd
		a.baseWindow = min(k.snd_wnd, uint32(max(4, budget/(3*mtu))))
		k.snd_wnd = a.baseWindow
		// Peers with similar socket budgets can fill their window before
		// a full MTU of ACKs accumulates. Keep the ACK clock moving without
		// forcing per-packet ACKs or adding traffic on tiny sockets.
		if pacing && budget >= 64<<10 && a.baseWindow >= 4 && a.baseWindow <= k.mtu/IKCP_OVERHEAD {
			k.ackBatch = int(a.baseWindow / 2)
		}
		a.wireBytes = uint64(mtu)
		if fec := s.fecEncoder; fec != nil {
			a.dataShards = fec.dataShards
			a.parityShards = fec.parityShards
			a.wireBytes = uint64((mtu*fec.shardSize + fec.dataShards - 1) / fec.dataShards)
		}
	}
	if pacing {
		k.setManualPacing(manualPacing{})
		// Start small sockets at roughly one buffer per 8 ms. A healthy
		// socket of at least 1 MiB keeps its uncapped fast path. Use a
		// finite starting point if that connection needs to back off.
		a.unlimited = budget >= 1<<20
		a.baseRate = uint32(max(minAutoRate, min(budget, 1<<23)*128))
		a.speed = a.baseRate
		if budget >= 64<<10 && !a.unlimited {
			a.probeLimit = 4 * a.baseRate
		}
		packets := min(maxBatchSize, max(1, budget/(6*mtuLimit)))
		// At a 64 KiB budget the usual seven-packet bucket empties
		// well before one timer wakeup at the healthy probe rate.
		// Allow up to one initial window, capped at a quarter batch.
		if window && a.probeLimit > 0 {
			packets = max(packets, min(int(a.baseWindow), maxBatchSize/4))
		}
		a.pacer = rate.NewLimiter(a.limit(), packets*mtuLimit)
		p := &sendPacer{Limiter: a.pacer}
		if window && a.unlimited {
			// Reserve half the effective socket budget for bursts and control.
			a.longWindow = uint32(min(1024, uint64(budget)/(2*a.wireBytes)))
		}
		if window && a.probeLimit > 0 {
			// Kernel receive queues pay per datagram even for short ACKs.
			// Reserve a packet slot on the smallest FEC sockets, and half
			// an MTU for the next tier. Keep the byte and burst limits.
			if budget >= 128<<10 {
				a.longWindow = 256
			}
			if a.dataShards > 0 {
				switch {
				case budget < 128<<10:
					a.smallFEC = true
					a.longWindow = 128
					p.packetFloor = min(mtuLimit, mtu+mtu/8)
				case budget < 256<<10:
					p.packetFloor = mtu / 2
					p.partialCredit = true
				}
			}
		}
		if window && a.probeLimit > 0 && s.l != nil {
			p.shared = s.l.pacing.peak(a.probeLimit, p.Burst())
		}
		if budget < 2*mtuLimit {
			// Two small datagrams can fill a one-packet receive queue even
			// if their combined payload fits. Give each its own pacing slot.
			p.minCharge = mtuLimit
		}
		s.rateLimiter.Store(p)
		if !a.unlimited {
			return k.snd_wnd, a.speed
		}
	}
	return k.snd_wnd, 0
}

func (a *sendControl) limit() rate.Limit {
	if a.unlimited && a.speed == a.baseRate {
		return rate.Inf
	}
	return rate.Limit(a.speed)
}

func (a *sendControl) pacedFlight(rtt int32) uint32 {
	rate := uint64(min(a.speed, a.baseRate))
	return uint32(rate * uint64(min(rtt, 1000)) / (1000 * a.wireBytes))
}

// ACKs for earlier short writes can establish a stable RTT before
// the first bulk write. Only use samples from this feedback period.
func (a *sendControl) steadyPath(k *KCP) bool {
	return !a.hadLoss && !a.queueDrop && a.speed == a.baseRate && k.minRTT > 8 &&
		k.rx_srtt > 0 && k.rx_srtt <= k.minRTT+k.minRTT/4
}

// A busy write can fill a 16-segment window before parity and the
// corresponding ACKs return. Admit up to one paced RTT immediately
// on a warm connection. The rate and the burst stay unchanged.
func (a *sendControl) probeBulkWrite(k *KCP) {
	if !a.smallFEC || k.timeouts.pacing != a || k.fecAckLimit == 0 ||
		k.snd_wnd != a.baseWindow || k.WaitSnd() < int(k.snd_wnd) ||
		k.rmt_wnd <= k.snd_wnd || k.snd_una < max(16, a.baseWindow) ||
		k.retransmits != a.retransmits || !a.steadyPath(k) {
		return
	}
	limit := min(a.maxWindow, k.rmt_wnd, 8*a.baseWindow, a.pacedFlight(k.minRTT))
	k.snd_wnd = max(k.snd_wnd, limit)
}

func (a *sendControl) endBulkProbe(now time.Time) {
	if a.bulkProbe {
		a.bulkProbe = false
		a.speed = a.baseRate
		a.pacer.SetLimitAt(now, a.limit())
	}
}

func (a *sendControl) stableFlight(k *KCP) bool {
	return a.steadyPath(k) && k.snd_buf.Len() >= int((k.snd_wnd+1)/2)
}

func (a *sendControl) cleanFlight(k *KCP) bool {
	return k.retransmits == a.retransmits && a.stableFlight(k)
}

// An isolated gap can pin UNA for an entire RTT. Allow a single
// earlier probe at the starting window if the sender is still busy.
// Later probes require a full window as usual.
func (a *sendControl) startupProbe(k *KCP, acked uint32) bool {
	if k.timeouts.pacing != a || k.snd_wnd != a.baseWindow || k.rmt_wnd <= k.snd_wnd || acked < 16 {
		return false
	}
	if a.uncappedPlain(k) && a.longWindow > k.snd_wnd {
		return acked >= k.snd_wnd/8 && a.cleanFlight(k)
	}
	// The last interactive packet can time out as a bulk write
	// fills a small window. Allow one retry after a group's worth
	// of progress, only while three quarters of the window is busy.
	if a.probeLimit == 0 || k.fecAckLimit == 0 || a.dataShards == 0 ||
		acked < (k.snd_wnd+1)/2 || k.snd_buf.Len() < int(k.snd_wnd-k.snd_wnd/4) {
		return false
	}
	retries := k.retransmits - a.retransmits
	return (retries == 0 || retries == 1 && acked >= uint32(a.dataShards)) && a.stableFlight(k)
}

func (a *sendControl) uncappedPlain(k *KCP) bool {
	return a.unlimited && a.dataShards == 0 && k.fecAckLimit == 0
}

func (a *sendControl) uncappedFEC(k *KCP) bool {
	return a.unlimited && a.dataShards > 0 && k.fecAckLimit > 0
}

// A moderate duplex flight can take several writes to fill a codeword.
// Use the same isolated-loss evidence at both ends of the ACK clock.
func (a *sendControl) spacedFEC(k *KCP) bool {
	return a != nil && a.uncappedFEC(k) && k.rx_srtt > 8 &&
		(a.singleGroup() || a.tailTicks > 0 && a.singleGaps >= 3) &&
		a.speed == a.baseRate && !a.queueDrop && k.rmt_wnd != 0 &&
		k.snd_buf.Len() >= 2*a.dataShards && k.snd_buf.Len() < 8*a.dataShards
}

// An interleaving peer and three quarters of a window still in flight
// allow a paced client to skip the intermediate 256-packet probe.
func (a *sendControl) earlyPacedProbe(k *KCP) bool {
	return a.probeLimit > 0 && k.snd_wnd >= a.maxWindow && k.snd_wnd < a.longWindow &&
		k.snd_wnd >= a.longWindow/2 && k.interleavedFEC() &&
		k.snd_buf.Len() >= int(k.snd_wnd-k.snd_wnd/4) && k.minRTT > int32(2*k.interval) &&
		k.rx_srtt <= k.minRTT+k.minRTT/8 && a.cleanFlight(k)
}

// Use the same ceiling for checking an early probe and applying growth.
// A busy paced client can take one extra step if the peer is interleaving
// and delivery is clean. Recheck on each sample without changing the rate
// or burst bucket.
func (a *sendControl) longLimit(k *KCP) uint32 {
	limit := a.longWindow
	if !a.unlimited && limit >= a.maxWindow && k.minRTT > 8 {
		if (k.snd_wnd >= limit && k.interleavedFEC() && a.cleanFlight(k)) || a.earlyPacedProbe(k) {
			limit *= 2
		}
		limit = min(limit, a.pacedFlight(k.minRTT))
	}
	return min(limit, k.rmt_wnd)
}

// A socket can drain repeatedly before an ACK arrives. With automatic
// pacing, allow up to one RTT of paced data on a busy path.
// Prefer the shortest sample from this interval so transient queueing
// does not increase the window. The token bucket's burst stays unchanged.
func (a *sendControl) growWindow(k *KCP, acked uint32, fast bool) uint32 {
	current, rtt := k.snd_wnd, k.minRTT
	// Beyond the role's normal limit require peer credit and normally
	// a full window of progress, except for the first busy probe.
	if a.pacer != nil && a.longWindow >= a.maxWindow && a.speed == a.baseRate &&
		rtt > 8 && current >= a.maxWindow && !a.hadLoss {
		limit := a.longLimit(k)
		if (acked >= current || a.startupProbe(k, acked)) && limit > current {
			// A shorter path needs stronger evidence of demand before
			// trying the extra window. All three ceilings still apply.
			long := rtt > int32(8*k.interval)
			saturated := rtt > int32(2*k.interval) && k.snd_buf.Len() >= int(current-current/4)
			if a.earlyPacedProbe(k) || a.uncappedFEC(k) && (long || saturated) && a.cleanFlight(k) && k.rx_srtt <= rtt+rtt/8 {
				// On the first saturated uncapped probe, allow another
				// window only if there is room for two triple steps.
				if saturated && current == a.maxWindow && a.uncappedFEC(k) && limit >= 6*current {
					return min(4*current, limit)
				}
				return min(3*current, limit)
			}
			return min(2*current, limit)
		}
		if limit >= current {
			return current
		}
		return max(a.maxWindow, limit)
	}
	target := a.baseWindow
	if fast && a.unlimited && a.speed == a.baseRate {
		// Uncapped sockets can probe one larger window on a busy short
		// path. Never use an unlimited rate to estimate bytes in flight.
		target = min(a.maxWindow, 2*target)
	} else if a.pacer != nil && !a.unlimited && rtt >= 0 {
		// A short-path rate probe must not also inflate the flight window.
		target = min(a.maxWindow, max(target, a.pacedFlight(rtt)))
	} else if rtt < 0 && current >= target {
		return current
	}
	step := max(1, a.baseWindow/16)
	if current >= a.baseWindow && target > current {
		if acked < (current+1)/2 {
			return current
		}
		step = current
		// Skip one startup step for a busy paced pair. The peer and
		// paced flight estimate bound this even below the role limit.
		if a.probeLimit > 0 && k.rmt_wnd > 2*current &&
			(acked >= current && k.interleavedFEC() && a.cleanFlight(k) || a.startupProbe(k, acked)) {
			step = min(k.rmt_wnd-current, 3*current)
		}
	} else if acked >= current {
		step = max(step, current)
	}
	return min(target, current+step)
}

type sendFeedback uint8

const (
	sendProgress sendFeedback = iota
	sendHold
	sendBackoff
)

// Classify feedback using this session's counters only. On a long FEC
// path a repair can race the RTO. Halving on each such timeout can shrink
// the flight below a codeword and cause more timeouts.
func (s *UDPSession) feedback(acked uint32) sendFeedback {
	k, a, e := s.kcp, s.adaptive, s.fecEncoder
	if a.queueDrop {
		return sendBackoff
	}
	retries := k.retransmits - a.retransmits
	if retries == 0 {
		return sendProgress
	}
	timeouts := retries - (k.ackRetries - a.ackRetries)
	// Before any reply, a handful of opening segments can time out
	// repeatedly. Their own RTO already backs off. Don't also reduce
	// the window and ACK rate of the transfer that follows.
	if k.timeouts.pacing == a && a.unlimited && a.dataShards > 0 && k.rmt_wnd != 0 &&
		k.rx_srtt == 0 && k.minRTT < 0 && k.snd_una == 0 && k.rcv_nxt == 0 &&
		k.snd_nxt > 0 && k.snd_nxt <= 4 && k.snd_queue.Len() == 0 && timeouts == retries {
		return sendHold
	}
	sparse := retries <= uint64(acked)/32

	// A busy stream with a steady RTT can lose a single ACK batch or a
	// recovery packet. Don't repeatedly halve an active window for isolated
	// losses. Keep the normal backoff for idle, stalled or congested paths.
	steady := k.timeouts.pacing == a && k.rmt_wnd > 0 && k.minRTT > 8 &&
		k.rx_srtt > 0 && k.rx_srtt <= k.minRTT+k.minRTT/4
	if steady && (a.probeLimit > 0 || a.uncappedPlain(k)) {
		if a.probeLimit > 0 && a.startupProbe(k, acked) {
			return sendProgress
		}
		// An isolated timeout in interactive traffic is not evidence
		// that the next bulk write has already filled a queue.
		if !a.hadLoss && retries == 1 && timeouts == 1 && acked > 0 && acked < 16 {
			return sendHold
		}
		busy := k.snd_buf.Len() >= int((k.snd_wnd+1)/2)
		if busy && a.uncappedPlain(k) && retries <= uint64(acked)/8 && timeouts <= uint64(acked)/16 {
			if sparse && timeouts == 0 && acked >= k.snd_wnd {
				return sendProgress
			}
			return sendHold
		}
		// A small socket can fill its initial window before two
		// complete FEC groups have been acknowledged.
		if busy && e != nil && k.snd_wnd <= a.baseWindow && acked >= uint32(max(16, e.dataShards)) &&
			retries <= uint64(acked)/16 && timeouts > 0 && timeouts <= max(1, uint64(acked)/32) {
			if retries == 1 && acked >= (k.snd_wnd+1)/2 && a.speed == a.baseRate && !a.hadLoss {
				return sendProgress
			}
			return sendHold
		}
		// After startup, hold on a single timeout in a full, busy
		// window. Extra probes beyond the role limit stay conservative.
		if busy && e != nil && k.snd_wnd > a.baseWindow && k.snd_wnd <= a.maxWindow &&
			retries == 1 && timeouts == 1 && acked >= max(64, k.snd_wnd) {
			return sendHold
		}
	}

	healthyFEC := e != nil && steady
	// A small paced window can straddle two feedback periods. Allow
	// one selective retry after half a sample, but only grow on a full
	// window at the normal sparse ratio.
	if healthyFEC && a.probeLimit > 0 && a.speed == a.baseRate && timeouts == 0 &&
		acked >= uint32(max(16, e.dataShards)) && retries <= max(1, uint64(acked)/32) {
		if sparse && acked >= k.snd_wnd {
			return sendProgress
		}
		return sendHold
	}
	// Large sockets can tolerate some timeouts after two codewords.
	if healthyFEC && a.unlimited && acked >= uint32(2*e.dataShards) &&
		retries <= uint64(acked)/8 && timeouts <= uint64(acked)/16 {
		// Only a full window with sparse retries may probe for growth.
		if acked >= k.snd_wnd && sparse && timeouts <= uint64(acked)/64 {
			return sendProgress
		}
		return sendHold
	}
	// A few ACK-driven retries alone need not indicate a full queue.
	if sparse && timeouts == 0 {
		return sendHold
	}
	return sendBackoff
}

// Sample on the existing KCP update clock. Busy paths can probe sooner,
// but losses and recovery still use the normal cooldown.
func (s *UDPSession) adjustSend(now time.Time) {
	a, k := s.adaptive, s.kcp
	if a == nil {
		return
	}
	// After an interactive write, one last partial group may have
	// no more data to carry its repair. Spend the remaining credit
	// just once when the newest PUSH has been idle for a tick.
	if a.tailTicks > 0 && a.tailBytes > 0 && k.timeouts.pacing == a && a.spacedFEC(k) {
		last := k.snd_buf.at(k.snd_buf.Len() - 1)
		if last.xmit == 1 && last.acked == 0 && currentMs()-last.ts >= k.interval {
			s.finishFECTail(a)
			a.tailTicks = 0
		}
	}
	acked := k.snd_una - a.una
	rtt := k.minRTT
	busy := acked >= k.snd_wnd
	feedback := s.feedback(acked)
	loss := feedback != sendProgress
	// Short paths need two clean windows to probe. On longer paths a
	// full window of ACKs can advance the paced flight estimate sooner.
	fast := a.pacer != nil && rtt >= 0 && rtt <= 8 &&
		uint64(acked) >= 2*uint64(k.snd_wnd) && k.snd_wnd >= a.baseWindow
	window := k.snd_wnd
	if !loss && acked > 0 && a.maxWindow > 0 {
		window = a.growWindow(k, acked, fast)
	}
	probeRate := fast && a.speed < a.probeLimit
	probeWindow := window > k.snd_wnd && (busy || a.startupProbe(k, acked)) && (rtt > 8 || fast && a.unlimited)
	earlyProbe := !loss && !a.hadLoss && a.speed >= a.baseRate && k.snd_wnd >= a.baseWindow &&
		(probeRate || probeWindow)
	if !earlyProbe && now.Before(a.next) {
		return
	}
	a.next = now.Add(min(time.Second, max(100*time.Millisecond, 2*time.Duration(k.rx_srtt)*time.Millisecond)))
	// An old pair of isolated retries should not permanently disable
	// interleaving. Probe again after two codewords of clean progress.
	// A hold, an idle period or a local queue drop is not evidence.
	a.pairProbe = a.dataShards > 0 && acked >= uint32(2*a.dataShards) &&
		!loss && k.retransmits == a.retransmits && k.rx_srtt > 8
	// After a full clean window, a busy small FEC socket may try
	// the rate of the next tier for one feedback period. Estimate
	// the flight from the original rate and keep the same bucket.
	smallProbe := a.smallFEC && k.timeouts.pacing == a && k.fecAckLimit > 0 &&
		k.rmt_wnd > k.snd_wnd && busy && k.snd_buf.Len() >= int(k.snd_wnd-k.snd_wnd/4) &&
		a.cleanFlight(k)
	// One delayed ACK for an interactive write can overlap the next
	// transfer. Keep the staggered schedule for that transfer alone,
	// without enabling a growth probe during the cooldown.
	a.plainHold = feedback == sendHold && a.uncappedPlain(k) && !a.hadLoss &&
		acked > 0 && acked < 16 && k.retransmits-a.retransmits == 1 && k.ackRetries == a.ackRetries
	a.hadLoss = loss
	a.promptACKs = 0
	if a.tailTicks > 0 {
		a.tailTicks--
	}
	a.retryRun = 0
	if a.gapTicks > 0 {
		a.gapTicks--
		if a.gapTicks == 0 {
			a.singleGaps = 0
		}
	}
	if a.burstTicks > 0 {
		a.burstTicks--
	}
	k.minRTT = -1
	a.ackRetries = k.ackRetries
	a.queueDrop, a.retransmits, a.una = false, k.retransmits, k.snd_una
	if feedback == sendHold || (!loss && acked == 0) {
		a.endBulkProbe(now)
		return
	}
	if a.maxWindow > 0 {
		if loss {
			k.snd_wnd = max(min(4, a.maxWindow), k.snd_wnd/2)
		} else {
			k.snd_wnd = window
		}
	}
	if a.pacer != nil {
		prev := a.speed
		a.bulkProbe = smallProbe
		switch {
		case loss:
			a.speed = max(minAutoRate, a.speed/2)
		case a.speed < a.baseRate:
			step := a.baseRate / 16
			if busy {
				step = max(step, a.speed)
			}
			a.speed = min(a.baseRate, a.speed+step)
		case smallProbe:
			a.speed = min(16<<20, 2*a.baseRate)
		case fast && a.probeLimit > 0:
			a.speed = min(a.probeLimit, 2*a.speed)
		default:
			a.speed = a.baseRate
		}
		if prev != a.speed {
			// Keep existing credit and outstanding reservations.
			a.pacer.SetLimitAt(now, a.limit())
		}
	}
}

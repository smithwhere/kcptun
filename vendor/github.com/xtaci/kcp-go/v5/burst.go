package kcp

// A large flight must also suffer a wave of timeouts to enter
// recovery. Use the sequence and RTT at the crossing, never the
// lifetime minimum RTT or a configured link speed.
const burstThreshold = 512

type burstRecovery struct {
	base, limit, sampleUntil, until    uint32
	nextProbe, baseRTT, started        uint32
	credit, refill, recvBase           uint32
	armed, feedback, rechecked, follow bool
	partialWindow                      bool
}

// Older peers leave ACK.frg at zero. Keep ordinary write and retry
// behavior unless both endpoints support the recovery mechanism.
// This is a scheduling hint only. It does not validate any ACK.
const burstAckTag byte = 0xb5

func (k *KCP) canAdvertiseBurst() bool {
	return k.stream != 0 && k.nocwnd != 0 && k.paceRate == 0 && k.snd_wnd > burstThreshold && k.rcv_wnd > burstThreshold
}

func (k *KCP) burstEligible() bool {
	return k.peerBurst && k.canAdvertiseBurst() && k.rmt_wnd != 0
}

// The first 32 timeouts in a flush have already been serviced.
// Separate the partial-delivery case from an entirely stalled flight.
func (k *KCP) beginBurst(now uint32) bool {
	b := &k.burst
	b.armed = false
	b.started = now
	if !k.burstEligible() || k.snd_buf.Len() <= burstThreshold {
		return false
	}
	// A hole at the head can hide substantial progress, even with
	// no cumulative ACKs. Check before either recovery path.
	// A long flight can have two delivered batches separated by
	// actual drops. Check the full flight before treating this as
	// reordering, but only when both sides made timely progress.
	if k.denseBurst() && !k.splitFlight(now) && !k.delayedBatch(now, k.snd_una-b.base) {
		if !b.rechecked && now-b.refill < 2*k.rx_rto {
			b.armed = true
			b.rechecked = true
		}
		return false
	}
	if k.beginFeedback(now) {
		return true
	}
	if k.snd_una-b.base > 8 ||
		k.rx_srtt <= 0 || uint32(k.rx_srtt) > k.rx_minrto || k.rx_rto > 2*k.rx_minrto {
		return false
	}
	// A few segments of setup traffic may have been acknowledged
	// while the large write was still queued. Sample from here.
	b.base = k.snd_una
	b.limit = 32
	b.sampleUntil = now + k.rx_rto
	b.baseRTT = uint32(k.rx_srtt)
	b.nextProbe = now + 8*k.rx_rto
	b.until = now + min(16000, 160*k.rx_rto)
	return true
}

// An empty queue within a single ACK train is not yet an idle link.
// During a stall, sample the next RTO. With partial delivery, keep
// tracking progress over a succession of probe intervals.
func (k *KCP) recoveringBurst(now uint32) bool {
	b := &k.burst
	if !k.burstEligible() || (k.WaitSnd() == 0 && now-k.pendingSince >= k.rx_rto) || _itimediff(now, b.until) >= 0 {
		*b = burstRecovery{}
		return false
	}
	advanced := k.snd_una - b.base
	// A reordered first flight can deliver most of the window just
	// after the timer fires. Exit either probe if fresh cumulative
	// ACKs and reverse delivery both show the gap has already closed.
	if advanced >= 640 && k.rcv_nxt-b.recvBase >= 768 && now-b.started <= min(125, 2*b.baseRTT) {
		*b = burstRecovery{}
		return false
	}
	// If the timer split a compressed ACK train, allow the remaining
	// ACKs to correct an unusually small estimate once. Check only the
	// first three RTTs. Use total incoming progress since arming,
	// but count only fresh cumulative ACKs since entering recovery.
	if b.follow {
		if now-b.sampleUntil > 3*b.baseRTT {
			b.follow = false
		} else if advanced >= 96 && k.rcv_nxt-b.recvBase >= max(192, 3*b.baseRTT) {
			b.follow = false
			b.limit = max(b.limit, min(k.snd_wnd/2, 3*min(advanced, k.rcv_nxt-b.recvBase)))
		}
	}
	if !b.feedback && _itimediff(now, b.sampleUntil) < 0 {
		if advanced >= 64 {
			// Leave room for compressed ACKs and for the next batch of
			// parity packets. An ACK train may release a whole window at once.
			b.limit = max(b.limit, 64, advanced-advanced/4)
			if advanced >= 96 && k.rcv_nxt-b.recvBase >= max(192, 3*b.baseRTT) && now-b.refill <= 3*b.baseRTT+k.interval {
				// Do not stall a fast two-way flow whose first ACK
				// arrived just after the initial timeout.
				b.limit = max(b.limit, min(k.snd_wnd/2, 2*advanced))
			}
		}
	} else if !b.feedback && b.limit < 64 {
		// The first useful ACKs can lag the timeout. If both peers
		// delivered just a few segments during the probe, avoid
		// releasing an entire window of overdue retries at once.
		reverse := k.rcv_nxt - b.recvBase
		if advanced >= 4 && advanced < 32 && reverse >= 4 && reverse < 32 &&
			now-k.pendingSince <= k.rx_rto && k.snd_buf.Len() > burstThreshold &&
			!k.denseBurst() && k.beginFeedback(now) {
			return true
		}
		*b = burstRecovery{}
		return false
	} else if now-k.pendingSince >= min(1500, 5*k.rx_rto) {
		*b = burstRecovery{}
		return false
	}
	if _itimediff(now, b.nextProbe) >= 0 {
		// When RTT returns near its pre-burst level, increase the
		// allowance gradually instead of immediately refilling the link.
		b.nextProbe = now + min(500, 3*k.rx_rto)
		if b.feedback {
			// Probe for more capacity only if returned ACKs keep up with
			// scheduled sends. Preserve room for delayed ACK trains.
			elapsed := now - b.sampleUntil
			expected := uint64(b.limit) * 750 * uint64(elapsed) / uint64(b.baseRTT) / 1000
			b.sampleUntil = now
			b.base = k.snd_una
			if uint64(advanced)*10 >= expected*9 && uint32(k.rx_srtt) <= b.baseRTT+k.interval/2 {
				atCeiling := b.limit == k.snd_wnd
				b.limit += max(1, b.limit/8)
				if b.limit >= k.snd_wnd && k.duplexCeiling(now) {
					// Reaching a full window is not evidence that an entire
					// window can be transmitted as a single burst. Renew
					// only after another window of reverse progress. If
					// the ACKs stop, the ordinary stall guard still wins.
					b.limit = k.snd_wnd
					b.recvBase = k.rcv_nxt
					b.partialWindow = false
					grace := 3 * (b.nextProbe - now)
					if b.until-now < grace {
						b.until = now + grace
					}
					return true
				}
				// Do not release a whole window when one busy reverse
				// flight straddles the probe. Preserve the old deadline,
				// credit and reverse base. A second short sample exits.
				if atCeiling && !b.partialWindow && k.fullDuplexWindow() &&
					b.baseRTT >= 125 && b.baseRTT <= 220 && now-k.pendingSince <= b.baseRTT &&
					k.rcv_nxt-b.recvBase >= k.rcv_wnd/2 {
					b.limit = k.snd_wnd
					b.partialWindow = true
					return true
				}
				if b.limit >= k.snd_wnd {
					*b = burstRecovery{}
					return false
				}
			} else if uint64(advanced)*4 < expected*3 && advanced >= 32 {
				// At the smallest window, allow a further small decrease
				// when delivered data falls short of the probe rate.
				b.limit = max(56, b.limit-b.limit/10)
			}
		} else if uint32(k.rx_srtt) <= b.baseRTT+k.interval/2 {
			b.limit += b.limit / 4
			if b.limit >= k.snd_wnd {
				*b = burstRecovery{}
				return false
			}
		}
	}
	return true
}

func (k *KCP) writable() bool {
	queued := k.WaitSnd()
	// Full flushes refresh the limit before waking a blocked writer.
	if k.burst.limit != 0 && queued >= int(k.burst.limit) {
		return false
	}
	return queued < int(k.snd_wnd)
}

// Caller holds mu. A runtime configuration change invalidates the sample.
func (s *UDPSession) cancelBurst() {
	active := s.kcp.burst.limit != 0
	s.kcp.burst = burstRecovery{}
	if active {
		s.notifyWriteEvent()
	}
}

// Check the middle of the outstanding flight. The tail can contain
// fresh writes even when the rest of the original flight was lost.
// Both callers require more than burstThreshold outstanding segments.
func (k *KCP) denseBurst() bool {
	var selective int
	for j := uint32(128); j < 384; j++ {
		if k.snd_buf.at(j).acked != 0 {
			selective++
			if selective > 96 {
				return true
			}
		}
	}
	return false
}

// Only reconsider a dense middle when most of the outstanding
// flight remains unacknowledged. Bound the scan even for large windows.
func (k *KCP) splitFlight(now uint32) bool {
	b := &k.burst
	age, ackAge := now-b.refill, k.pendingSince-b.refill
	common := min(k.snd_una-b.base, k.rcv_nxt-b.recvBase)
	if b.baseRTT < 80 || b.baseRTT > 400 || age > 3*b.baseRTT+k.interval ||
		ackAge < 2*b.baseRTT || ackAge > age || common < max(192, b.baseRTT+b.baseRTT/4) {
		return false
	}
	sent, acked := k.sentSample()
	return sent > burstThreshold && acked*2 < sent
}

// New data can be queued at the tail before this flush reaches it.
// Only transmitted segments belong in the delivery sample.
func (k *KCP) sentSample() (sent, acked int) {
	n := min(k.snd_buf.Len(), 1024)
	for i := 0; i < n; i++ {
		seg := k.snd_buf.at(uint32(i))
		if seg.xmit == 0 {
			break
		}
		sent++
		if seg.acked != 0 {
			acked++
		}
	}
	return
}

// When a gap holds up cumulative ACKs on a long path, corroborate
// delivery in both directions with unique out-of-order segments.
// Never project capacity from receive-side buffering by itself.
func (k *KCP) delayedBatch(now, seen uint32) bool {
	b := &k.burst
	age, ackAge := now-b.refill, k.pendingSince-b.refill
	reverse := k.rcv_nxt - b.recvBase
	// On a shorter path accept only a timely second batch. Do not
	// turn a delayed low-rate sample into a high delivery estimate.
	if b.baseRTT < 125 && (!k.fullDuplexWindow() || b.baseRTT < 80 || age > 3*b.baseRTT+k.interval) {
		return false
	}
	if b.baseRTT > 220 || age < 2*b.baseRTT || age > 4*b.baseRTT ||
		ackAge < b.baseRTT || ackAge > age || min(seen, reverse) < 64 ||
		uint64(reverse)+uint64(k.rcv_buf.Len()) < 384 {
		return false
	}
	sent, acked := k.sentSample()
	return sent > burstThreshold && acked >= 96 && 2*acked < sent && uint64(seen)+uint64(acked) >= 384
}

// An early train of cumulative ACKs followed by a wave of timeouts
// can indicate tail drop. Selectively acknowledged data beyond the gap
// points to reordering instead. Allow at most one recheck per crossing.
func (k *KCP) beginFeedback(now uint32) bool {
	b := &k.burst
	seen := k.snd_una - b.base
	if !k.burstEligible() || seen > k.snd_wnd || k.snd_buf.Len() <= burstThreshold ||
		k.rx_srtt <= 0 || k.rx_srtt > 400 || k.rx_rto > 1200 {
		return false
	}
	age := now - b.refill
	if seen < 10 {
		// A shallow queue may only pass a handful of segments before
		// dropping the rest. Require progress after arming, not a late
		// setup ACK or an old sample from a previous flight.
		if seen < 4 || !k.freshBurstAck(now) {
			return false
		}
	}
	limit := b.initialLimit(seen, k.pendingSince, uint32(k.rx_srtt))
	// Two short ACK trains can appear as one slightly larger sample.
	// Only use the lower starting rate when the other side is also slow.
	if seen >= 24 && seen < 32 && age > 2*b.baseRTT && k.rcv_nxt-b.recvBase < 32 && b.baseRTT != 0 {
		limit = max(64, uint32(k.rx_srtt))
	}
	// On a fast link a delayed final ACK can make the first
	// delivery sample look much slower than the link. If BOTH peers
	// have already moved nearly a whole probe flight by this timeout,
	// leave headroom for two more ACK batches. Ignore stale samples
	// and one-way pressure. Never infer capacity from receive traffic
	// alone, especially on asymmetric paths.
	if b.baseRTT != 0 && age <= 4*b.baseRTT+k.interval {
		common := min(seen, k.rcv_nxt-b.recvBase)
		if age <= 3*b.baseRTT+k.interval {
			if b.baseRTT >= 80 && common >= max(192, b.baseRTT+b.baseRTT/4) {
				// Recover from two partial batches on a long path
				// without immediately refilling the entire window.
				limit = max(limit, min(k.snd_wnd-k.snd_wnd/8, 3*common))
			} else if common >= max(96, 2*b.baseRTT-b.baseRTT/2) {
				// When two batches have already arrived, reserve space
				// for one more. Keep the bypass for a full-window sample.
				if common >= max(192, 3*b.baseRTT) && 3*common < k.snd_wnd {
					limit = max(limit, 2*common)
				} else {
					limit = max(limit, 3*common)
				}
			}
		} else if b.baseRTT >= 80 && common >= max(192, 2*b.baseRTT) && age <= 3*b.baseRTT+2*k.interval {
			limit = max(limit, min(k.snd_wnd-k.snd_wnd/8, 3*common))
		} else if common >= max(192, 3*b.baseRTT) && seen >= age {
			// A timeout on the second ACK train can miss the first
			// cutoff by just one flush. Require twice as much delivery
			// in each direction and leave room for one more batch.
			limit = max(limit, 2*common)
		}
	}
	// A compressed early ACK train can both hide the second batch
	// and overstate sustained delivery while most slots are unacknowledged.
	if k.delayedBatch(now, seen) {
		ceiling := k.snd_wnd - k.snd_wnd/8
		// Keep this floor monotone as new cumulative ACKs arrive.
		limit = min(ceiling, max(limit, 6*uint32(k.rx_srtt)))
	}
	if limit >= k.snd_wnd {
		return false
	}
	k.startFeedback(now, limit, seen, age)
	return true
}

func (k *KCP) startFeedback(now, limit, seen, age uint32) {
	b := &k.burst
	b.base = k.snd_una
	// A pair of delayed, modest batches can accumulate on a small
	// link. They do not justify a fast restart from reverse data alone.
	received := k.rcv_nxt - b.recvBase
	b.follow = limit < 4*uint32(k.rx_srtt) && b.baseRTT != 0 && age <= 5*b.baseRTT+k.interval &&
		received >= 128 && (age <= 2*b.baseRTT+k.interval || min(seen, received) >= 96 || received >= 192)
	b.baseRTT = uint32(k.rx_srtt)
	b.feedback = true
	b.limit = limit
	b.refill = now
	b.sampleUntil = now
	b.nextProbe = now + max(650, 4*b.baseRTT)
	b.until = now + 16000
}

// Avoid a slow restart on fast paths with shallow queues. Estimate a
// starting delivery rate from cumulative progress at the last ACK,
// allowing 24 ms for ACK compression. Ignore sparse samples.
// Leave enough slots to cover the observed rate over a full
// RTT plus one third for batching. A full-window estimate bypasses
// recovery entirely.
func (b *burstRecovery) initialLimit(seen, lastAck, srtt uint32) uint32 {
	// Few deliveries before the first timeout suggest a very small
	// queue. Start lower, but retain at least one RTT of pipe space
	// on longer paths. Normal ACK progress can raise this estimate.
	if seen < 24 {
		return max(64, srtt)
	}
	limit := max(112, min(480, srtt*2))
	if b.baseRTT == 0 || seen < 64 {
		return limit
	}
	elapsed := lastAck - b.refill
	span := uint32(24)
	if elapsed > b.baseRTT {
		span = max(span, elapsed-b.baseRTT)
	}
	// Require a clear margin over the initial probe. A compressed
	// ACK on an otherwise quiet reverse path can overstate delivery.
	if 2*uint64(seen) >= 5*uint64(span) {
		limit = max(limit, uint32(uint64(seen)*uint64(srtt)*4/(3*uint64(span))))
	}
	return limit
}

// Share a small bucket among new data and retries. A full bucket
// covers at most two timer ticks. Never accumulate idle-window credit.
const feedbackTick uint32 = 5

func (b *burstRecovery) refillCredit(now uint32) {
	ms := min(now-b.refill, 2*feedbackTick)
	b.refill = now
	rate := b.limit * 750 / b.baseRTT
	b.credit = min(max(1000, rate*2*feedbackTick), b.credit+ms*rate)
}

// During the first flight a single ACK for a fresh write near the tail
// can otherwise schedule almost the entire window for immediate retry.
// A shallow two-way queue leaves large gaps on both sides. Limit only
// the influence of a distant ACK, never ACK processing or RTO deadlines.
func (k *KCP) sparseFlight() bool {
	b := &k.burst
	if !b.armed || b.rechecked || !k.burstEligible() || k.rx_srtt <= 0 || k.rx_srtt > 400 || k.rx_rto > 1200 {
		return false
	}
	seen, received := k.snd_una-b.base, k.rcv_nxt-b.recvBase
	// A second small batch may already be on its way back.
	// Require both directions to have delivered a comparable prefix.
	// Either end may see the larger of two short partial batches.
	// Match the same evidence when the sender and receiver are reversed.
	if seen >= 48 && b.baseRTT > 0 && b.baseRTT < 75 && k.fullDuplexWindow() {
		seen, received = min(seen, received), max(seen, received)
	}
	if seen < 4 || received < 4 || seen >= 48 || received >= 72 ||
		(max(seen, received) >= 32 && min(seen, received) < 24) {
		return false
	}
	// Many out-of-order arrivals can make the receive prefix look
	// small even when the peer is sending at high speed.
	return k.rcv_buf.Len() < 64 && k.freshBurstAck(currentMs())
}

func (k *KCP) freshBurstAck(now uint32) bool {
	b := &k.burst
	age, ackAge := now-b.refill, k.pendingSince-b.refill
	return b.baseRTT != 0 && ackAge > 0 && ackAge >= b.baseRTT/2 && ackAge <= age && age <= 2*k.rx_rto
}

// On a busy, reordered link let the next ACK batch cancel redundant
// repairs. Keep all the gap evidence, and always serve overdue slots.
func (k *KCP) reorderedFlight() bool {
	// For a longer RTT require twice the reorder depth and an
	// outstanding initial flight before splitting a batch of repairs.
	depth := k.rcv_buf.Len()
	short := depth >= 96 && k.rx_srtt > 0 && k.rx_srtt < 75
	deep := depth >= 192 && k.rx_srtt >= 75 && k.rx_srtt < 125 && k.fullDuplexWindow() && k.burst.armed
	return (short || deep) && !k.closing &&
		k.burst.limit == 0 && k.reorderWait == 0 && k.fastresend == 2 && k.burstEligible()
}

func (k *KCP) fullDuplexWindow() bool {
	return k.snd_wnd == 1024 && k.rcv_wnd == 1024
}

// Called after a successful feedback probe. Keep the paced ceiling
// only on a long two-way flight with a fresh cumulative ACK.
func (k *KCP) duplexCeiling(now uint32) bool {
	b := &k.burst
	return k.fullDuplexWindow() && b.baseRTT >= 125 && b.baseRTT <= 220 &&
		k.rcv_nxt-b.recvBase >= k.rcv_wnd && now-k.pendingSince <= b.baseRTT
}

// A distant ACK may cause dozens of fast repairs before the first
// timeout. On a longer path look for a partly delivered large flight.
// Otherwise retain the short-queue test for two small prefixes.
// Do not disarm the normal timeout path on inconclusive samples.
func (k *KCP) earlyCredit(now uint32) bool {
	b := &k.burst
	if b.baseRTT >= 75 && (b.baseRTT < 125+min(30, k.interval) || k.longRepairSample()) {
		return k.partialRepair(now)
	}
	if !k.fullDuplexWindow() || k.closing || b.baseRTT == 0 || b.baseRTT >= 75 ||
		now-b.refill < b.baseRTT || k.snd_buf.Len() <= burstThreshold ||
		min(k.snd_una-b.base, k.rcv_nxt-b.recvBase) < 24 || !k.sparseFlight() || k.denseBurst() {
		return false
	}
	if !k.beginFeedback(now) {
		return false
	}
	b.armed = false
	b.started = now
	return true
}

// The long path needs a matching current RTT, not just an old sample.
func (k *KCP) longRepairSample() bool {
	return k.burst.baseRTT >= 140 && k.burst.baseRTT <= 200 && k.rx_srtt >= 140 && k.rx_srtt <= 200
}

// At a wave of repairs, require timely delivery and a sparse
// sample of the slots actually sent. An ACK near the end of a
// large flight can mark hundreds of slots lost at once.
func (k *KCP) partialRepair(now uint32) bool {
	b := &k.burst
	if !b.armed || b.rechecked || b.limit != 0 || !k.fullDuplexWindow() ||
		k.closing || !k.burstEligible() || k.fastresend != 2 || k.reorderWait != 0 ||
		k.rx_srtt <= 0 || k.rx_srtt > 200 || k.rx_rto > 800 || k.snd_buf.Len() < 768 {
		return false
	}
	age := now - b.refill
	seen, reverse := k.snd_una-b.base, k.rcv_nxt-b.recvBase
	grace := min(12, k.interval/2)
	lag := now - k.pendingSince
	sampleRTT := b.baseRTT
	// A delayed setup ACK can inflate the pre-flight RTT by one flush.
	// Reclassify only when the current RTT and cumulative progress agree.
	// Keep the original sample intact for the normal timeout path.
	long := k.longRepairSample()
	crossing := !long && b.baseRTT >= 125
	if crossing {
		ackAge := k.pendingSince - b.refill
		if k.rx_srtt < 80 || k.rx_srtt >= 125 || ackAge < 75 || ackAge >= 125 {
			return false
		}
		sampleRTT = uint32(k.rx_srtt)
	}
	if age > 3*sampleRTT+k.interval || age+grace < sampleRTT || lag > sampleRTT+grace ||
		!k.freshBurstAck(now) || max(seen, reverse) >= 384 ||
		uint64(reverse)+uint64(k.rcv_buf.Len()) >= 512 {
		return false
	}
	sent, acked := k.sentSample()
	if sent < 768 || 3*acked >= sent || uint64(seen)+uint64(acked) >= 512 {
		return false
	}

	if long {
		// Both prefixes must arrive on the first return trip. A
		// compressed partial train may otherwise trigger hundreds
		// of fast repairs before timeout-based recovery can start.
		// Require a small group of distinct ACKs beyond the gap
		// so an isolated late ACK cannot trigger feedback.
		if min(seen, reverse) < 112 || max(seen, reverse) >= 256 || age >= 2*sampleRTT ||
			lag > k.interval || k.pendingSince-b.refill+grace < sampleRTT ||
			k.rcv_buf.Len() > 256 || acked < 8 || 4*acked >= sent {
			return false
		}
	} else if crossing || sampleRTT < 80 || min(seen, reverse) < 96 || age < sampleRTT || lag > sampleRTT {
		// A hole can hide a whole delivery batch. Count distinct arrivals
		// on each side only if a transmitted slot beyond half a window was
		// acknowledged. Never raise the rate estimate using selective ACKs.
		if k.rx_srtt < 80 || seen < 8 || seen+uint32(acked) < 96 || !k.tailDelivery(sent) {
			return false
		}
		back := reverse + uint32(k.rcv_buf.Len())
		// On a nearly one-way flight demand cumulative progress and
		// a distant ACK. A few short echo messages are not bulk data.
		if back < 96 && (back > 8 || seen < 96 || seen >= 256) {
			return false
		}
	}
	// Do not infer a full-window rate from a compressed first ACK.
	// Leave space for later batches and keep the normal probe and
	// early exit rules if a reordered flight completes quickly.
	budget := min(k.snd_wnd-k.snd_wnd/8, max(7*uint32(k.rx_srtt), 3*min(seen, reverse)))
	k.startFeedback(now, budget, seen, age)
	b.armed = false
	b.started = now
	return true
}

// Stop before any newly queued, unsent tail. The caller measured at
// most one 1024-slot window and holds the session lock.
func (k *KCP) tailDelivery(sent int) bool {
	for i := sent - 1; i >= burstThreshold; i-- {
		if k.snd_buf.at(uint32(i)).acked != 0 {
			return true
		}
	}
	return false
}

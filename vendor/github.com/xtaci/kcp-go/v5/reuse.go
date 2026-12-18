package kcp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"net"
	"time"
)

// Only window control segments use this tag. Older peers reply with a
// plain WINS, which is not sufficient evidence to interrupt a live stream.
const reuseTag = 0xc7

type reuseProbe struct {
	token uint64
	reply chan uint32
}

func (k *KCP) sendWindowCheck(cmd byte, token uint64) {
	var packet [IKCP_OVERHEAD]byte
	seg := segment{conv: k.conv, cmd: cmd, frg: reuseTag, wnd: k.wnd_unused(),
		ts: uint32(token >> 32), sn: uint32(token), una: k.rcv_nxt}
	seg.encode(packet[:])
	k.output(packet[:], len(packet))
}

func (k *KCP) answerWindowCheck(frg byte, sn, ts, una uint32) {
	p := k.reuse
	if p == nil || frg != reuseTag || p.token != uint64(ts)<<32|uint64(sn) {
		return
	}
	select {
	case p.reply <- una:
	default:
	}
}

// pendingSince already tracks cumulative progress and new transmissions.
// Never infer loss just from the age of this timestamp.
func (k *KCP) needsWindowCheck(now uint32) bool {
	return k.canCheckWindow() && now-k.pendingSince >= max(uint32(100), uint32(k.rx_srtt))
}

func (k *KCP) canCheckWindow() bool {
	return k.snd_una != 0 && k.rmt_wnd != 0 && k.reuse == nil && k.paceQueued.Load() == 0
}

func (k *KCP) idleForReuse(now uint32) bool {
	return k.needsWindowCheck(now) && now-k.lastInbound >= max(uint32(100), uint32(k.rx_srtt)) &&
		k.snd_queue.Len() == 0 &&
		(k.snd_buf.Len() == 0 || (k.snd_buf.Len() <= 4 && now-k.pendingSince >= k.rx_rto))
}

func (k *KCP) quietSender(now uint32, minimum time.Duration) bool {
	return k.canCheckWindow() && k.snd_queue.Len() == 0 && k.snd_buf.Len() <= 4 &&
		time.Duration(now-k.pendingSince)*time.Millisecond >= minimum &&
		time.Since(k.lastWindowCheck) >= 100*time.Millisecond
}

// A delayed ACK can inflate SRTT by a flush interval even on a short
// path. Use a measured fast reply only within that margin, after a quiet
// period in both directions. The probe still has the original time limit.
func (k *KCP) fitsCheckBudget(now uint32, budget time.Duration) bool {
	if !k.quietSender(now, budget) {
		return false
	}
	rtt := time.Duration(k.rx_srtt) * time.Millisecond
	if rtt <= budget {
		return true
	}
	return k.minReplyMs != 0 && time.Duration(k.minReplyMs)*time.Millisecond <= budget &&
		rtt <= budget+time.Duration(k.interval)*time.Millisecond &&
		time.Duration(now-k.lastInbound)*time.Millisecond >= budget
}

// A final unconfirmed write can be the local FIN. On an otherwise
// quiet path the last writer may have exited while the reader waits
// for a peer that has restarted. Allow scheduling jitter only when
// there is a small outstanding tail and no active writer.
func (k *KCP) shortCheckWait(now uint32, limit time.Duration) time.Duration {
	quick := min(limit, 5*time.Millisecond)
	if limit > quick && k.snd_buf.Len() > 0 && k.minReplyMs != 0 &&
		time.Duration(k.minReplyMs)*time.Millisecond <= limit &&
		time.Duration(k.rx_srtt)*time.Millisecond <= limit+time.Duration(k.interval)*time.Millisecond &&
		time.Duration(now-k.lastInbound)*time.Millisecond >= quick &&
		k.quietSender(now, quick) {
		return limit
	}
	if !k.fitsCheckBudget(now, quick) {
		return 0
	}
	if k.lastWindowCheck.IsZero() && k.minReplyMs != 0 &&
		time.Duration(k.minReplyMs)*time.Millisecond <= quick &&
		time.Duration(now-k.lastInbound)*time.Millisecond >= quick {
		return limit
	}
	return quick
}

// PendingOutput includes transmitted data still waiting for its ACK.
func (s *UDPSession) PendingOutput() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kcp.WaitSnd() != 0
}

// Cold reports a previously used but no longer recently confirmed path.
// The caller may start a fresh UDP conversation for NEW sockets only.
func (s *UDPSession) Cold() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kcp.idleForReuse(currentMs())
}

// PeerMissing checks continuity. Only a matching control reply with
// a reset cumulative sequence and no intervening progress is evidence of
// missing peer state. No data or peer address is transferred between paths.
func (s *UDPSession) PeerMissing(ctx context.Context, budget time.Duration) bool {
	s.mu.Lock()
	k := s.kcp
	now := currentMs()
	eligible := k.needsWindowCheck(now)
	if budget > 0 {
		budget = k.shortCheckWait(now, budget)
		eligible = budget > 0
	}
	if s.isClosed() || !eligible || s.l != nil || ctx.Err() != nil {
		s.mu.Unlock()
		return false
	}
	var entropy [8]byte
	rand.Read(entropy[:])
	probe := &reuseProbe{binary.LittleEndian.Uint64(entropy[:]), make(chan uint32, 1)}
	k.lastWindowCheck = time.Now()
	k.reuse = probe
	before, inbound := k.snd_una, k.rcv_nxt
	wait := time.Duration(min(uint32(2000), max(uint32(250), 2*k.rx_rto))) * time.Millisecond
	if budget > 0 {
		wait = min(wait, budget)
	}
	k.sendWindowCheck(IKCP_CMD_WASK, probe.token)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		k.reuse = nil
		s.mu.Unlock()
	}()

	// Retry just the tagged control packet, never the SYN or payload.
	// Keep the original deadline even if scheduling the retry was slow.
	retry := budget > 5*time.Millisecond
	first := wait
	if retry {
		first = wait / 2
	}
	deadline := time.Now().Add(wait)
	timer := time.NewTimer(first)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-s.die:
			return false
		case una := <-probe.reply:
			s.mu.Lock()
			defer s.mu.Unlock()
			return una == 0 && ctx.Err() == nil && !s.isClosed() &&
				k.snd_una == before && k.rcv_nxt == inbound && k.rmt_wnd != 0
		case <-timer.C:
			if !retry {
				return false
			}
			retry = false
			s.mu.Lock()
			if ctx.Err() != nil || s.isClosed() || k.snd_una != before || k.rcv_nxt != inbound ||
				k.rmt_wnd == 0 || k.snd_queue.Len() != 0 || k.snd_buf.Len() > 4 || !time.Now().Before(deadline) {
				s.mu.Unlock()
				return false
			}
			k.sendWindowCheck(IKCP_CMD_WASK, probe.token)
			s.mu.Unlock()
			timer.Reset(time.Until(deadline))
		}
	}
}

// An unknown source that already acknowledges data from this peer cannot be
// the start of a new KCP conversation. In particular, do not selectively ACK
// its out-of-sequence PUSH: that would suppress retransmission on the original
// path when a short-lived NAT mapping reverts. Preserve first-flight reordering
// (nonzero sn with una == 0) and never reassign a live session to another IP.
func (l *Listener) orphaned(data []byte, fecFlag uint16, addr net.Addr, conv uint32) bool {
	switch fecFlag {
	case typeData:
		data = data[fecHeaderSizePlus2:]
	case typeOOB, typeParity:
		return false
	}
	if len(data) < IKCP_OVERHEAD {
		return false
	}
	if data[4] == IKCP_CMD_WASK && data[5] == reuseTag && len(data) == IKCP_OVERHEAD &&
		binary.LittleEndian.Uint32(data[20:]) == 0 {
		// Use the regular encrypted output queue. Do not publish the transient
		// responder, consume a backlog slot or hand an orphan to smux.
		// A raw control segment is understood by FEC and non-FEC clients.
		// A temporary route must not inject a new FEC sequence.
		if l.replyLimit == nil || !l.replyLimit.Allow() {
			return true
		}
		s := newUDPSession(conv, 0, 0, l, l.conn, false, addr, l.block)
		token := uint64(binary.LittleEndian.Uint32(data[8:]))<<32 | uint64(binary.LittleEndian.Uint32(data[12:]))
		s.mu.Lock()
		s.kcp.sendWindowCheck(IKCP_CMD_WINS, token)
		s.mu.Unlock()
		s.Close()
		return true
	}
	return binary.LittleEndian.Uint32(data[16:]) != 0
}

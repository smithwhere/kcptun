package kcp

import (
	"net"
	"testing"
	"time"
)

func TestProgressAndBackpressure(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.NoDelay(1, 10, 2, 1)
	if k.stalled(60000) {
		t.Fatal("idle connection replaced")
	}
	k.Send([]byte("x"))
	k.flush(IKCP_FLUSH_FULL)
	k.pendingSince = ^uint32(1000)
	now := k.pendingSince + 3000
	if k.stalled(now-1) || !k.stalled(now) {
		t.Fatal("wrong threshold across clock wrap")
	}
	k.rmt_wnd = 0
	if k.stalled(now) {
		t.Fatal("peer flow control is not a failure")
	}
	k.rmt_wnd = 32
	k.rx_rto = 1000
	if k.stalled(now) || !k.stalled(now+1000) {
		t.Fatal("RTT allowance missing")
	}
	k.paceRate = 100
	if k.stalled(now + 1000) {
		t.Fatal("local pacing was treated as a lost path")
	}
	k.parse_una(1)
	if k.stalled(now + 1000) {
		t.Fatal("fully acknowledged send window replaced")
	}
}

func TestPacedTimerStartsAtTransmit(t *testing.T) {
	sends := 0
	k := NewKCP(1, func([]byte, int) { sends++ })
	k.NoDelay(1, 10, 2, 1)
	k.paceRate = 131072
	k.Send([]byte("a"))
	k.Send([]byte("b"))
	k.flush(IKCP_FLUSH_FULL)
	first, _ := k.snd_buf.Peek()
	if first.queued == nil || sends != 1 || k.paceQueued.Load() != 1 {
		t.Fatal("one stamp required for the coalesced datagram")
	}
	first.resendts = currentMs() - 1
	first.fastack = 3
	k.flush(IKCP_FLUSH_FULL)
	if sends != 1 || first.xmit != 1 {
		t.Fatal("resent a datagram still waiting for the limiter")
	}
	first.fastack = 0
	stamp := first.queued
	tx := currentMs()
	stamp.sent.Store(uint64(tx) + 1)
	k.paceQueued.Add(-1)
	k.flush(IKCP_FLUSH_FULL)
	if sends != 1 || first.queued != nil || first.resendts != tx+first.rto {
		t.Fatal("timer was not based on transmit time")
	}
	first.resendts = currentMs() - 1
	k.flush(IKCP_FLUSH_FULL)
	if sends != 2 || first.xmit != 2 {
		t.Fatal("true timeout did not retransmit")
	}
	k.parse_una(2)
}

func TestPacedQueueDropReleasesTimer(t *testing.T) {
	s := &UDPSession{kcp: NewKCP(1, nil), chPostProcessing: make(chan sendRequest), die: make(chan struct{})}
	s.kcp.paceQueued.Add(1)
	stamp := new(sendStamp)
	if err := s.enqueuePostProcessing(sendRequest{buffer: defaultBufferPool.Get(), stamp: stamp}); err != nil {
		t.Fatal(err)
	}
	if stamp.sent.Load() == 0 || s.kcp.paceQueued.Load() != 0 {
		t.Fatal("queue drop left a permanently pending segment")
	}
}

func TestPacedLiveReservationDoesNotRetransmit(t *testing.T) {
	sink, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	s, err := DialWithOptions(sink.LocalAddr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startPacedWait(t, s)
	time.Sleep(300 * time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	first, ok := s.kcp.snd_buf.Peek()
	if !ok || first.xmit != 1 || first.queued == nil || first.queued.sent.Load() != 0 {
		t.Fatal("timer ran while still queued")
	}
}

func TestPacingBudgetBounds(t *testing.T) {
	k := NewKCP(1, nil)
	k.NoDelay(1, 10, 2, 1)
	k.WndSize(128, 512)
	k.paceRate = 1
	slots, rto := k.paceBudget()
	if slots != 4 || rto != IKCP_RTO_MAX {
		t.Fatalf("slow %d,%d", slots, rto)
	}
	k.paceQueued.Store(4)
	if n, _ := k.paceBudget(); n != 0 {
		t.Fatalf("exceeded queue limit by %d", n)
	}
	k.Send([]byte("probe"))
	k.paceCredit = func() float64 { return 96000 }
	if n, _ := k.paceBudget(); n < 32 {
		t.Fatalf("unnecessary initial throttling %d", n)
	}
	k.paceRate = ^uint32(0)
	k.NoDelay(1, 5000, 2, 1)
	if n, r := k.paceBudget(); n != 124 || r < k.rx_rto {
		t.Fatalf("overflow %d,%d", n, r)
	}
}

func TestReorderHoldAndRealLoss(t *testing.T) {
	for _, ms := range []uint16{0, 20} {
		count := 0
		k := NewKCP(42, func([]byte, int) { count++ })
		k.NoDelay(1, 10, 2, 1)
		k.reorderWait = ms
		for range 3 {
			k.Send(make([]byte, k.mss))
		}
		k.flush(IKCP_FLUSH_FULL)
		first, _ := k.snd_buf.Peek()
		k.parse_ack(1)
		k.parse_fastack(1, currentMs())
		k.parse_ack(2)
		k.parse_fastack(2, currentMs())
		k.flush(IKCP_FLUSH_FULL)
		if ms == 0 {
			if count != 4 {
				t.Fatal("default fast retransmission was delayed")
			}
		} else {
			if count != 3 {
				t.Fatal("first gap triggered immediate retransmission")
			}
			first.gapSince = uint16(currentMs()) - ms
			k.flush(IKCP_FLUSH_FULL)
			if count != 4 {
				t.Fatal("a persistent gap must retransmit")
			}
		}
		k.parse_una(3)
	}
}
func TestGaugesAggregateAcrossResetAndClose(t *testing.T) {
	var a, b queueGauges
	stats := newSnmp()
	a.update(stats, 10, 12, 14)
	b.update(stats, 1, 2, 3)
	if q := stats.Copy(); q.RingBufferSndQueue != 11 || q.RingBufferRcvQueue != 14 || q.RingBufferSndBuffer != 17 {
		t.Fatalf("sum %+v", q)
	}
	stats.Reset()
	b.update(stats, 0, 0, 0)
	if q := stats.Copy(); q.RingBufferSndQueue != 10 || q.RingBufferRcvQueue != 12 || q.RingBufferSndBuffer != 14 {
		t.Fatalf("other session lost %+v", q)
	}
	a.update(stats, 0, 0, 0)
	if q := stats.Copy(); q.RingBufferSndQueue|q.RingBufferRcvQueue|q.RingBufferSndBuffer != 0 {
		t.Fatalf("not drained %+v", q)
	}
}

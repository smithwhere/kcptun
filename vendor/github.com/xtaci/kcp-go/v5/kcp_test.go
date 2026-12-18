package kcp

import "testing"

func TestPacedAdmissionAndReordering(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	k.fecEnabled = true
	k.NoDelay(1, 10, 2, 1)
	k.WndSize(1024, 512)
	k.SetMtu(1322)
	if k.sendWindow() != 1024 {
		t.Fatal("unlimited transport changed")
	}
	k.pacing.rate = 131072
	k.update_ack(40)
	if n := k.sendWindow(); n < 4 || n > 8 || k.pacing.timeout < 100 {
		t.Fatalf("unexpected pacing window %d, RTO floor %d", n, k.pacing.timeout)
	}
	k.WndSize(2, 512)
	if k.sendWindow() != 2 {
		t.Fatal("expanded the configured window")
	}
	k.WndSize(1024, 512)
	k.pacing = pacingWindow{}
	k.Send(make([]byte, 3*int(k.mss)))
	k.flush(IKCP_FLUSH_FULL)
	first, _ := k.snd_buf.Peek()
	if !k.parse_ack(2) || k.parse_ack(2) {
		t.Fatal("counted a duplicate ACK")
	}
	k.parse_fastack(2, currentMs())
	first.fastack = 2
	k.flush(IKCP_FLUSH_FULL)
	if first.xmit != 1 {
		t.Fatal("retransmitted during the reordering allowance")
	}
	first.gapSince -= 20
	k.flush(IKCP_FLUSH_FULL)
	if first.xmit != 2 {
		t.Fatal("failed to retransmit a persistent gap")
	}
	k.parse_una(k.snd_nxt)
}

func TestStalledRequiresOutstandingData(t *testing.T) {
	k := NewKCP(1, func([]byte, int) {})
	if k.stalled(60000) {
		t.Fatal("idle path was marked stalled")
	}
	k.snd_buf.Push(segment{})
	k.pendingSince = ^uint32(0) - 50
	if k.stalled(100) || !k.stalled(4000) {
		t.Fatal("invalid stall detection across clock wrap")
	}
	k.rmt_wnd = 0
	if k.stalled(4000) {
		t.Fatal("peer backpressure counted as lost transport")
	}
}

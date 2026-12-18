package kcp

import (
	"testing"
)

func localQueueSender(t *testing.T, depth int) (*KCP, chan sendRequest) {
	t.Helper()
	k := NewKCP(41, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	k.stream = 1
	k.snd_wnd, k.rcv_wnd, k.rmt_wnd = 1024, 1024, 1024
	k.rx_srtt, k.rx_rto = 94, 300
	k.peerBurst = true
	k.snd_una = ^uint32(50)
	k.snd_nxt = k.snd_una
	q := make(chan sendRequest, devBacklog)
	for i := 0; i < depth; i++ {
		q <- sendRequest{}
	}
	k.localOut = q
	if k.Send(make([]byte, k.mss)) != 0 {
		t.Fatal("head")
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.Len() != 1 {
		t.Fatal("the first head must be allowed")
	}
	if k.Send(make([]byte, 200*k.mss)) != 0 {
		t.Fatal("tail")
	}
	return k, q
}

func TestLocalQueueAdmission(t *testing.T) {
	for _, c := range []struct{ depth, want int }{
		{0, 200}, {63, 200}, {64, 64}, {100, 28}, {127, 1}, {128, 0}, {256, 0}, {devBacklog, 0},
	} {
		k, q := localQueueSender(t, c.depth)
		before := k.snd_nxt
		tick := k.flush(IKCP_FLUSH_FULL)
		if k.snd_nxt-before != uint32(c.want) || k.snd_queue.Len() != 200-c.want || k.WaitSnd() != 201 {
			t.Errorf("depth %d admitted %d want %d", c.depth, k.snd_nxt-before, c.want)
		}
		if c.want < 200 && (tick == 0 || tick > feedbackTick) {
			t.Errorf("delayed retry %d", tick)
		}
		for len(q) > 0 {
			<-q
		}
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_nxt-before != 200 || k.snd_queue.Len() != 0 || k.snd_buf.at(200).xmit != 1 {
			t.Fatal("tail did not drain")
		}
	}
}

func TestLocalQueueRepair(t *testing.T) {
	k, _ := localQueueSender(t, 512)
	head := k.snd_buf.at(0)
	head.resendts = currentMs() - 1
	head.fastack = 0
	k.ack_push(3, 17)
	k.flush(IKCP_FLUSH_ACKONLY)
	if len(k.acklist) != 0 || k.snd_queue.Len() != 200 || k.snd_buf.at(0).xmit != 1 {
		t.Fatal("ack flush admitted data or dropped ACK")
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.at(0).xmit != 2 || k.snd_queue.Len() != 200 {
		t.Fatal("due retry suppressed or new data admitted")
	}
	k.closing = true
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_queue.Len() != 0 || k.snd_buf.at(200).xmit != 1 {
		t.Fatal("failed final flush")
	}
}

func TestLocalQueueGuards(t *testing.T) {
	for _, set := range []func(*KCP){
		func(k *KCP) { k.peerBurst = false },
		func(k *KCP) { k.stream = 0 },
		func(k *KCP) { k.localOut = nil },
		func(k *KCP) { k.snd_wnd = 512 },
		func(k *KCP) { k.rcv_wnd = 512 },
		func(k *KCP) { k.closing = true },
		func(k *KCP) { k.nocwnd = 0; k.cwnd = 512 },
	} {
		k, _ := localQueueSender(t, 500)
		set(k)
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_queue.Len() != 0 {
			t.Fatal("unexpected hold")
		}
	}
	k, _ := localQueueSender(t, 500)
	k.rmt_wnd = 0
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_queue.Len() != 200 {
		t.Fatal("zero window")
	}
}

func TestLocalQueueCredit(t *testing.T) {
	k, q := localQueueSender(t, 120)
	now := currentMs()
	k.burst = burstRecovery{base: k.snd_una, baseRTT: 150, limit: 512, credit: 16000, refill: now, feedback: true, until: now + 5000, started: now, nextProbe: now + 500}
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.Len() != 9 || k.snd_queue.Len() != 192 || k.burst.credit < 8000 {
		t.Fatalf("lost feedback credit %+v", k.burst)
	}
	for len(q) > 0 {
		<-q
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.Len() < 17 {
		t.Fatal("saved credit not reusable")
	}
}

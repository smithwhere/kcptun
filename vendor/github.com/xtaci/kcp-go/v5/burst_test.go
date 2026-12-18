package kcp

import (
	"sync/atomic"
	"testing"
	"time"
)

func burstSender() *KCP {
	k := wrappedSender()
	k.rcv_wnd = 1024
	k.peerBurst = true
	for i := uint32(256); i < 1024; i++ {
		k.snd_buf.Push(segment{sn: k.snd_una + i, xmit: 1, cmd: IKCP_CMD_PUSH, conv: 13, rto: 100, resendts: currentMs() - 1})
	}
	k.snd_nxt = k.snd_una + 1024
	k.pendingSince = currentMs() - 100
	k.rx_srtt = 50
	k.rx_rto = 100
	k.burst = burstRecovery{armed: true, base: k.snd_una}
	return k
}

func TestBurstProgress(t *testing.T) {
	k := burstSender()
	k.flush(IKCP_FLUSH_FULL)
	if k.burst.limit != 32 || k.snd_buf.at(31).xmit != 2 || k.snd_buf.at(32).xmit != 1 {
		t.Fatal("first flight")
	}
	k.parse_ack(k.snd_una + 150)
	k.parse_una(k.snd_una + 140)
	k.shrink_buf()
	k.pendingSince = currentMs()
	k.flush(IKCP_FLUSH_FULL)
	if k.burst.limit < 105 || k.snd_buf.at(0).xmit != 2 || k.snd_buf.at(10).xmit != 1 || k.writable() {
		t.Fatal("progress or late ACK")
	}
	if k.recoveringBurst(k.burst.until) || !k.writable() {
		t.Fatal("did not expire")
	}
}

func TestBurstGuard(t *testing.T) {
	for _, change := range []func(*KCP){
		func(k *KCP) { k.stream = 0 }, func(k *KCP) { k.nocwnd = 0 }, func(k *KCP) { k.paceRate = 1 },
		func(k *KCP) { k.rmt_wnd = 0 }, func(k *KCP) { k.rx_srtt = 150 }, func(k *KCP) { k.burst.base -= 9 },
		func(k *KCP) { k.snd_buf.Discard(512) }, func(k *KCP) { k.snd_wnd = 128 },
	} {
		k := burstSender()
		change(k)
		if k.beginBurst(currentMs()) {
			t.Fatal("unexpected recovery")
		}
	}
	k := burstSender()
	if !k.beginBurst(^uint32(33)) || !k.recoveringBurst(1) || k.recoveringBurst(k.burst.sampleUntil) {
		t.Fatal("no feedback or rollover")
	}
}

func TestBurstSample(t *testing.T) {
	for _, n := range []uint32{0, 1, 31, 32, 64, 512} {
		k := burstSender()
		now := ^uint32(20)
		k.burst.base -= 2
		if !k.beginBurst(now) {
			t.Fatal("setup traffic")
		}
		k.parse_una(k.snd_una + n)
		k.shrink_buf()
		k.pendingSince = now + 50
		k.recoveringBurst(now + 50)
		if (n >= 64) != k.recoveringBurst(now+100) {
			t.Fatalf("progress %d", n)
		}
		if n >= 64 && k.burst.limit < n-n/4 {
			t.Fatal("sample truncated")
		}
	}
}

func TestBurstSessionOptions(t *testing.T) {
	for _, set := range []func(*UDPSession){
		func(s *UDPSession) { s.SetWindowSize(128, 512) },
		func(s *UDPSession) { s.SetStreamMode(false); s.SetStreamMode(true) },
		func(s *UDPSession) { s.SetNoDelay(1, 10, 2, 0) },
		func(s *UDPSession) { s.SetRateLimit(64000); s.SetRateLimit(0) },
	} {
		k := burstSender()
		k.beginBurst(currentMs())
		s := &UDPSession{kcp: k, chWriteEvent: make(chan struct{}, 1)}
		set(s)
		if k.burst != (burstRecovery{}) || len(s.chWriteEvent) != 1 {
			t.Fatal("stale recovery")
		}
	}
}

func TestBurstOverdue(t *testing.T) {
	k := burstSender()
	k.beginBurst(currentMs())
	tail := k.snd_buf.at(1000)
	tail.resendts = currentMs() - 1501
	k.flush(IKCP_FLUSH_FULL)
	if tail.xmit != 2 || k.snd_buf.at(999).xmit != 1 {
		t.Fatal("original timer not respected")
	}
}

func TestBurstFinalFlush(t *testing.T) {
	k := burstSender()
	k.beginBurst(currentMs())
	s := &UDPSession{kcp: k, die: make(chan struct{}), chPostProcessing: make(chan sendRequest)}
	atomic.AddUint64(&DefaultSnmp.CurrEstab, 1) // hand-constructed session
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if k.snd_buf.at(1000).xmit != 2 {
		t.Fatal("due data deferred on close")
	}
}

func TestBurstIdle(t *testing.T) {
	k := burstSender()
	now := currentMs() - 201
	k.beginBurst(now)
	k.parse_una(k.snd_una + 128)
	k.shrink_buf()
	k.pendingSince = now + 50
	k.recoveringBurst(now + 50)
	k.parse_una(k.snd_nxt)
	k.shrink_buf()
	k.pendingSince = now + 200
	if !k.recoveringBurst(now+201) || !k.writable() {
		t.Fatal("ACK train")
	}
	if k.recoveringBurst(now + 300) {
		t.Fatal("idle")
	}
}

func TestBurstResume(t *testing.T) {
	k := burstSender()
	now := currentMs()
	k.beginBurst(now)
	k.parse_una(k.snd_una + 128)
	k.shrink_buf()
	k.recoveringBurst(now + 50)
	n := k.burst.limit
	k.rx_srtt = 125
	k.pendingSince = k.burst.nextProbe
	if !k.recoveringBurst(k.pendingSince) || k.burst.limit != n {
		t.Fatal("unexpected ramp")
	}
	k.rx_srtt = 45
	k.pendingSince = k.burst.nextProbe
	if !k.recoveringBurst(k.pendingSince) || k.burst.limit <= n {
		t.Fatal("no ramp")
	}
}

// WINS can reopen a full receive window immediately before Close.
// Moving queued writes into the buffer during the last flush must not
// re-arm recovery and strand retries behind the first batch.
func TestBurstCloseCrossing(t *testing.T) {
	k := burstSender()
	k.snd_buf.Discard(960)
	k.shrink_buf()
	for range 512 {
		k.snd_queue.Push(segment{})
	}
	s := &UDPSession{kcp: k, die: make(chan struct{}), chPostProcessing: make(chan sendRequest)}
	atomic.AddUint64(&DefaultSnmp.CurrEstab, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if k.snd_buf.Len() != 576 {
		t.Fatal("queued writes not admitted")
	}
	for i := uint32(0); i < 576; i++ {
		want := uint32(1)
		if i < 64 {
			want = 2
		}
		if k.snd_buf.at(i).xmit != want {
			t.Fatalf("slot %d sent %d times, want %d", i, k.snd_buf.at(i).xmit, want)
		}
	}
}

func TestBurstRequiresPeer(t *testing.T) {
	k := burstSender()
	k.peerBurst = false
	if k.beginBurst(currentMs()) {
		t.Fatal("legacy peer")
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.at(1000).xmit != 2 {
		t.Fatal("legacy tail held")
	}
}
func TestBurstAckOnly(t *testing.T) {
	k := NewKCP(91, func([]byte, int) {})
	k.stream = 1
	k.NoDelay(0, 30, 2, 1)
	k.WndSize(1024, 1024)
	var out []byte
	k.output = func(p []byte, n int) { out = append(out, p[:n]...) }
	k.ack_push(1, 2)
	k.probe = IKCP_ASK_TELL | IKCP_ASK_SEND
	k.flush(IKCP_FLUSH_FULL)
	if len(out) != 3*IKCP_OVERHEAD || out[4] != IKCP_CMD_ACK || out[5] != burstAckTag || out[IKCP_OVERHEAD+5] != 0 || out[2*IKCP_OVERHEAD+5] != 0 {
		t.Fatal("control field leaked")
	}
	ack := out[:IKCP_OVERHEAD]
	if k.Input(ack, IKCP_PACKET_REGULAR, false) != 0 || !k.peerBurst {
		t.Fatal("capability")
	}
	ack[5] = 0
	if k.Input(ack, IKCP_PACKET_REGULAR, false) != 0 || k.peerBurst {
		t.Fatal("plain ACK")
	}
	out = nil
	k.WndSize(128, 512)
	k.ack_push(2, 3)
	k.flush(IKCP_FLUSH_ACKONLY)
	if len(out) != IKCP_OVERHEAD || out[5] != 0 {
		t.Fatal("default client advertised")
	}
}

func TestPartialFlight(t *testing.T) {
	for _, rtt := range []int32{57, 180} {
		k := burstSender()
		k.burst.base -= 32
		k.rx_srtt = rtt
		k.rx_rto = uint32(rtt * 2)
		k.flush(IKCP_FLUSH_FULL)
		if !k.burst.feedback || k.snd_buf.at(0).xmit != 2 || k.snd_buf.at(1000).xmit != 1 {
			t.Fatal("missing feedback recovery", rtt)
		}
		k.peerBurst = false
		k.flush(IKCP_FLUSH_FULL)
		if k.burst.limit != 0 || k.snd_buf.at(1000).xmit != 2 {
			t.Fatal("peer fallback")
		}
	}
	k := burstSender()
	k.burst.base -= 64
	for i := uint32(1); i <= 97; i++ {
		k.parse_ack(k.snd_una + 128 + i)
	}
	k.flush(IKCP_FLUSH_FULL)
	if k.burst.feedback {
		t.Fatal("reordered")
	}
}

func TestFeedbackCredit(t *testing.T) {
	k := burstSender()
	k.burst.base -= 32
	now := ^uint32(4)
	if !k.beginBurst(now) || !k.burst.feedback {
		t.Fatal("setup")
	}
	b := &k.burst
	b.refillCredit(0)
	if b.credit != 5*(b.limit*750/b.baseRTT) {
		t.Fatal("wrapped clock")
	}
	b.refillCredit(300)
	if b.credit != 10*(b.limit*750/b.baseRTT) {
		t.Fatal("idle catchup")
	}
	k.parse_una(k.snd_nxt)
	k.shrink_buf()
	for range 512 {
		k.snd_queue.Push(segment{})
	}
	k.flush(IKCP_FLUSH_ACKONLY)
	if k.snd_buf.Len() != 0 || k.snd_queue.Len() != 512 {
		t.Fatal("spent on ACK")
	}
}

func TestFeedbackTrain(t *testing.T) {
	k := burstSender()
	k.burst.base -= 160
	for j := uint32(1); j <= 96; j++ {
		k.parse_ack(k.snd_nxt - j)
	}
	if !k.beginBurst(100) || !k.burst.feedback {
		t.Fatal("fresh selective ACKs")
	}
	before := k.burst.limit
	now := k.burst.nextProbe
	k.pendingSince = now
	k.parse_una(k.snd_una + 220)
	k.shrink_buf()
	if !k.recoveringBurst(now) || k.burst.limit >= before {
		t.Fatal("failed to adapt")
	}
}

func TestFeedbackReserve(t *testing.T) {
	k := burstSender()
	k.burst.base -= 32
	if !k.beginBurst(currentMs()) {
		t.Fatal("setup")
	}
	k.parse_una(k.snd_nxt - 6)
	k.shrink_buf()
	k.pendingSince = currentMs()
	k.burst.credit = 6000
	for range 128 {
		k.snd_queue.Push(segment{})
	}
	k.flush(IKCP_FLUSH_FULL)
	n := k.snd_buf.Len() - 6
	if n < 6 || n > 17 || k.snd_buf.at(0).xmit != 2 {
		t.Fatal("admission", n)
	}
	for j := 1; j < n+6; j++ {
		if k.snd_buf.at(uint32(j)).xmit != 1 {
			t.Fatal("double spend", j)
		}
	}
}

func TestFeedbackBandwidth(t *testing.T) {
	b := burstRecovery{refill: ^uint32(29), baseRTT: 56}
	if b.initialLimit(144, 45, 60) != 480 {
		t.Fatal("fast ACK train at rollover")
	}
	if b.initialLimit(32, 45, 60) != 120 || b.initialLimit(144, 155, 60) != 120 {
		t.Fatal("compressed or late ACKs")
	}
	k := burstSender()
	k.burst = b
	k.burst.base = k.snd_una - 480
	k.pendingSince = 45
	if k.beginFeedback(100) {
		t.Fatal("over full rate")
	}
}

func TestFeedbackRecheck(t *testing.T) {
	k := burstSender()
	k.burst.base -= 50
	k.burst.refill = currentMs()
	for i := uint32(128); i < 240; i++ {
		k.parse_ack(k.snd_una + i)
	}
	now := currentMs()
	if k.beginBurst(now) || !k.burst.armed || !k.burst.rechecked {
		t.Fatal("did not wait for a second wave")
	}
	retry := k.burst
	if k.beginBurst(now+50) || k.burst.armed {
		t.Fatal("repeated recheck")
	}
	k.burst = retry
	k.parse_una(k.snd_una + 242)
	k.shrink_buf()
	if !k.beginBurst(now+70) || !k.burst.feedback || k.burst.armed {
		t.Fatal("second flight")
	}
}
func TestFeedbackLimited(t *testing.T) {
	for _, delta := range []uint32{10, 14, 23} {
		k := burstSender()
		k.burst.base -= delta
		if !k.beginBurst(currentMs()) || !k.burst.feedback || k.burst.limit != 64 {
			t.Fatal("short delivery", delta)
		}
		k.rmt_wnd = 0
		if k.recoveringBurst(currentMs()) || k.burst != (burstRecovery{}) {
			t.Fatal("zero window")
		}
	}
}
func TestFeedbackNoProgress(t *testing.T) {
	k := burstSender()
	k.burst.base -= 40
	now := ^uint32(301)
	k.pendingSince = now
	if !k.beginBurst(now) || !k.recoveringBurst(now+499) || k.recoveringBurst(now+500) {
		t.Fatal("stall or clock rollover")
	}
	k.parse_una(k.snd_una + 1)
	k.shrink_buf()
	if k.burst != (burstRecovery{}) || !k.writable() {
		t.Fatal("stale credit")
	}
}
func TestFeedbackClose(t *testing.T) {
	k := burstSender()
	k.burst.base -= 100
	if !k.beginBurst(currentMs()) || !k.burst.feedback {
		t.Fatal("setup")
	}
	k.parse_una(k.snd_una + 512)
	k.shrink_buf()
	for range 256 {
		k.snd_queue.Push(segment{})
	}
	s := &UDPSession{kcp: k, die: make(chan struct{}), chPostProcessing: make(chan sendRequest)}
	atomic.AddUint64(&DefaultSnmp.CurrEstab, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if k.burst != (burstRecovery{}) || k.snd_buf.Len() != 768 || k.snd_buf.at(511).xmit != 2 || k.snd_buf.at(767).xmit != 1 {
		t.Fatal("last flush held back")
	}
}

func TestFeedbackTwoWayProgress(t *testing.T) {
	for _, tc := range []struct{ sent, recv, elapsed, want uint32 }{
		{130, 120, 140, 360}, {130, 0, 140, 120}, {0, 120, 140, 0},
		{130, 120, 240, 120}, {64, 120, 140, 120}, {130, 72, 140, 120},
		{400, 400, 140, 0},
	} {
		k := burstSender()
		k.burst.base -= tc.sent
		k.burst.recvBase = ^uint32(57)
		k.rcv_nxt = k.burst.recvBase + tc.recv
		k.burst.refill = ^uint32(80)
		k.burst.baseRTT = 55
		k.rx_srtt = 60
		k.pendingSince = k.burst.refill + 130
		ok := k.beginFeedback(k.burst.refill + tc.elapsed)
		if ok != (tc.want != 0) || k.burst.limit != tc.want {
			t.Fatal(tc, ok, k.burst.limit)
		}
	}
}

func TestShortQueueFeedback(t *testing.T) {
	for _, tc := range []struct {
		seen, ack, age uint32
		want           bool
	}{
		{0, 60, 112, false}, {3, 60, 112, false}, {4, 60, 112, true}, {9, 55, 112, true},
		{8, 12, 112, false}, {9, 113, 112, false}, {8, 60, 201, false}, {9, ^uint32(1), 112, false},
	} {
		k := burstSender()
		k.burst.baseRTT = 60
		k.burst.base -= tc.seen
		k.burst.refill = ^uint32(30)
		k.pendingSince = k.burst.refill + tc.ack
		if got := k.beginFeedback(k.burst.refill + tc.age); got != tc.want || got && k.burst.limit != 64 {
			t.Fatal(tc, got, k.burst)
		}
	}
}
func TestSecondTrainEstimate(t *testing.T) {
	for _, tc := range []struct{ sent, recv, age, want uint32 }{
		{301, 308, 210, 602}, {269, 283, 221, 538}, {274, 199, 213, 398},
		{301, 0, 210, 118}, {301, 191, 210, 118}, {301, 308, 251, 118}, {200, 208, 220, 118},
	} {
		k := burstSender()
		b := &k.burst
		b.base -= tc.sent
		b.recvBase = k.rcv_nxt - tc.recv
		b.refill = ^uint32(90)
		b.baseRTT = 55
		k.interval = 30
		k.rx_srtt = 59
		k.pendingSince = b.refill + 180
		if !k.beginFeedback(b.refill+tc.age) || b.limit != tc.want {
			t.Fatal(tc, b)
		}
	}
}

func TestLateDuplexTrain(t *testing.T) {
	for _, tc := range []struct{ elapsed, progress, reverse, want uint32 }{
		{100, 128, 216, 384}, {180, 128, 216, 384}, {181, 128, 216, 64}, {100, 95, 216, 64}, {100, 128, 190, 64}, {100, 300, 400, 512},
	} {
		k := burstSender()
		b := &k.burst
		b.base -= 18
		b.baseRTT = 60
		b.recvBase = k.rcv_nxt - 142
		b.refill = ^uint32(144)
		k.rx_srtt = 60
		k.pendingSince = b.refill + 88
		if !k.beginFeedback(b.refill+110) || !b.follow {
			t.Fatal("not armed", b)
		}
		k.snd_una += tc.progress
		k.rcv_nxt = b.recvBase + tc.reverse
		k.pendingSince = b.sampleUntil + tc.elapsed
		if !k.recoveringBurst(k.pendingSince) || b.limit != tc.want {
			t.Fatal(tc, b)
		}
		if tc.want > 64 && b.follow {
			t.Fatal("not consumed")
		}
	}
}
func TestLowRateProbe(t *testing.T) {
	k := burstSender()
	k.burst.base -= 12
	if !k.beginFeedback(currentMs()) {
		t.Fatal("not active")
	}
	for range 3 {
		k.snd_una += 40
		k.pendingSince = k.burst.nextProbe
		if !k.recoveringBurst(k.pendingSince) || k.burst.limit < 56 || k.burst.limit >= 64 {
			t.Fatal(k.burst)
		}
	}
}

func TestEarlySparseGap(t *testing.T) {
	for _, tc := range []struct {
		seen, recv, distance, want uint32
		enabled                    bool
	}{
		{8, 12, 800, 64, true}, {28, 24, 160, 64, true}, {8, 12, 100, 100, true},
		{32, 12, 800, 800, true}, {8, 32, 800, 800, true}, {8, 0, 800, 800, true},
		{8, 12, 800, 800, false}, {8, 12, 128, 128, true}, {8, 12, 129, 64, true},
	} {
		k := burstSender()
		k.burst.base -= tc.seen
		k.burst.recvBase = k.rcv_nxt - tc.recv
		k.burst.baseRTT = 60
		k.burst.refill = currentMs() - 100
		k.pendingSince = k.burst.refill + 65
		k.peerBurst = tc.enabled
		ack := k.snd_una + tc.distance
		k.parse_ack(ack)
		k.parse_fastack(ack, 0)
		if k.snd_buf.at(tc.distance).acked == 0 || k.snd_buf.at(tc.want-1).fastack != 1 || k.snd_buf.at(tc.want).fastack != 0 {
			t.Fatal(tc)
		}
		k.burst.armed = false
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_buf.at(tc.distance).xmit != 1 || k.snd_buf.at(700).xmit != 2 {
			t.Fatal("late ACK or RTO lost", tc)
		}
	}
}

func TestShortSampleRecheck(t *testing.T) {
	k := burstSender()
	now := ^uint32(60)
	b := &k.burst
	b.base -= 6
	b.baseRTT = 60
	b.refill = now - 100
	k.pendingSince = now - 40
	for i := uint32(128); i < 228; i++ {
		k.parse_ack(k.snd_una + i)
	}
	if k.beginBurst(now) || b.limit != 0 || !b.armed || !b.rechecked {
		t.Fatal("recheck and fallback overlap", b)
	}
}
func TestSparseGuards(t *testing.T) {
	for _, alter := range []func(*KCP){
		func(k *KCP) { k.rx_srtt = 401 }, func(k *KCP) { k.rx_rto = 1201 },
		func(k *KCP) { k.peerBurst = false }, func(k *KCP) { k.burst.rechecked = true },
		func(k *KCP) { k.paceRate = 1 }, func(k *KCP) { k.nocwnd = 0 },
		func(k *KCP) { k.rcv_wnd = 512 }, func(k *KCP) { k.rmt_wnd = 0 },
		func(k *KCP) {
			for j := uint32(1); j <= 64; j++ {
				k.parse_data(segment{sn: k.rcv_nxt + j})
			}
		},
	} {
		k := burstSender()
		b := &k.burst
		b.refill = currentMs() - 100
		b.baseRTT = 60
		b.base -= 9
		b.recvBase = k.rcv_nxt - 12
		k.pendingSince = b.refill + 65
		if !k.sparseFlight() {
			t.Fatal("not eligible")
		}
		alter(k)
		if k.sparseFlight() {
			t.Fatal("unguarded sparse sample")
		}
	}
}
func TestSparseRecovery(t *testing.T) {
	k := burstSender()
	b := &k.burst
	b.base -= 8
	b.recvBase = k.rcv_nxt - 12
	b.refill = currentMs() - 105
	b.baseRTT = 60
	k.pendingSince = b.refill + 60
	for j := uint32(800); j < 802; j++ {
		sn := k.snd_una + j
		k.parse_ack(sn)
		k.parse_fastack(sn, 0)
	}
	k.flush(IKCP_FLUSH_FULL)
	if b.armed || !b.feedback || b.limit != 64 || k.snd_buf.at(0).xmit != 2 || k.snd_buf.at(800).xmit != 1 || k.snd_buf.at(700).xmit != 1 {
		t.Fatal("sparse retry", b)
	}
	k.snd_buf.at(700).resendts = currentMs() - 1501
	k.flush(IKCP_FLUSH_FULL)
	if k.snd_buf.at(700).xmit != 2 {
		t.Fatal("overdue retry was suppressed")
	}
}
func TestLateEstimateCorrection(t *testing.T) {
	k := burstSender()
	b := &k.burst
	b.base -= 184
	b.recvBase = k.rcv_nxt - 206
	b.refill = ^uint32(140)
	b.baseRTT = 56
	k.rx_srtt = 62
	k.pendingSince = b.refill + 177
	if !k.beginFeedback(b.refill+216) || !b.follow || b.limit != 124 {
		t.Fatal("estimate", b)
	}
	k.snd_una += 150
	k.pendingSince = b.sampleUntil + 161
	if !k.recoveringBurst(k.pendingSince) || b.follow || b.limit != 450 {
		t.Fatal("correction", b)
	}
}

func TestReorderedFirstFlight(t *testing.T) {
	for _, seen := range []uint32{0, 1, 3, 5, 8, 20} {
		k := burstSender()
		b := &k.burst
		b.base -= seen
		now := ^uint32(14)
		b.refill = now - 105
		for j := uint32(128); j < 225; j++ {
			k.parse_ack(k.snd_una + j)
		}
		if k.beginBurst(now) || b.limit != 0 || !b.armed || !b.rechecked {
			t.Fatal("first wave", seen, b)
		}
		if k.beginBurst(now+30) || b.limit != 0 || b.armed {
			t.Fatal("second wave", seen, b)
		}
	}
}
func TestSparseProbeFeedback(t *testing.T) {
	for _, tc := range []struct {
		sent, recv, selective uint32
		want                  bool
	}{
		{0, 12, 0, false}, {3, 12, 0, false}, {10, 0, 0, false}, {9, 18, 0, true}, {13, 25, 96, true}, {13, 25, 97, false}, {31, 31, 0, true}, {32, 31, 0, false}, {15, 32, 0, false},
	} {
		k := burstSender()
		b := &k.burst
		now := ^uint32(70)
		b.refill = now - 100
		b.baseRTT = 50
		b.recvBase = k.rcv_nxt
		k.pendingSince = b.refill
		if !k.beginBurst(now) || b.feedback {
			t.Fatal("probe", tc, b)
		}
		k.parse_una(k.snd_una + tc.sent)
		k.shrink_buf()
		for j := uint32(128); j < 128+tc.selective; j++ {
			k.parse_ack(k.snd_una + j)
		}
		k.rcv_nxt += tc.recv
		k.pendingSince = now + 50
		if k.recoveringBurst(now+100) != tc.want || b.feedback != tc.want || tc.want && b.limit < 64 {
			t.Fatal(tc, b)
		}
	}
}

func TestSplitFlightBounds(t *testing.T) {
	for _, tc := range []struct {
		rtt, sent, received, age, ack, selective uint32
		want                                     bool
	}{
		{95, 226, 293, 262, 233, 473, true}, {167, 285, 269, 437, 388, 316, true},
		{95, 226, 293, 262, 233, 511, true}, {95, 226, 293, 262, 233, 512, false},
		{79, 226, 293, 211, 177, 326, false}, {95, 191, 303, 262, 233, 401, false},
		{95, 226, 0, 262, 233, 411, false}, {95, 226, 293, 316, 233, 330, false},
		{95, 226, 293, 262, 189, 321, false}, {95, 226, 293, 262, 263, 321, false},
	} {
		k := burstSender()
		k.interval = 30
		k.rx_srtt = int32(tc.rtt + 5)
		b := &k.burst
		b.baseRTT = tc.rtt
		b.base -= tc.sent
		b.recvBase = k.rcv_nxt - tc.received
		b.refill = ^uint32(180)
		k.pendingSince = b.refill + tc.ack
		for j := uint32(128); j < 128+tc.selective; j++ {
			k.parse_ack(k.snd_una + j)
		}
		if k.beginBurst(b.refill+tc.age) != tc.want || b.feedback != tc.want || tc.want && b.limit != 3*min(tc.sent, tc.received) {
			t.Fatal(tc, b)
		}
	}
}
func TestShortQueueBatches(t *testing.T) {
	for _, tc := range []struct {
		sent, recv uint32
		want       bool
	}{
		{33, 62, true}, {31, 32, true}, {47, 71, true}, {48, 70, false}, {47, 72, false}, {23, 33, false}, {33, 23, false},
	} {
		k := burstSender()
		b := &k.burst
		b.baseRTT = 60
		b.base -= tc.sent
		b.recvBase = k.rcv_nxt - tc.recv
		b.refill = currentMs() - 100
		k.pendingSince = b.refill + 65
		if k.sparseFlight() != tc.want {
			t.Fatal(tc, b)
		}
	}
}
func TestFollowPrefix(t *testing.T) {
	for _, received := range []uint32{96, 127, 128, 142} {
		k := burstSender()
		b := &k.burst
		b.baseRTT = 60
		b.base -= 18
		b.recvBase = k.rcv_nxt - received
		b.refill = currentMs() - 110
		k.pendingSince = b.refill + 60
		if !k.beginBurst(b.refill+110) || b.follow != (received >= 128) {
			t.Fatal(received, b)
		}
	}
}

func TestRapidDeliveryAfterTimeout(t *testing.T) {
	for _, tc := range []struct {
		advanced, reverse, age uint32
		escape                 bool
	}{
		{640, 768, 100, true}, {639, 768, 100, false}, {640, 767, 100, false}, {640, 768, 101, false}, {800, 0, 50, false},
	} {
		for _, seen := range []uint32{0, 52} {
			k := burstSender()
			b := &k.burst
			now := ^uint32(75)
			b.refill = now - 110
			b.baseRTT = 55
			b.base -= seen
			b.recvBase = k.rcv_nxt
			if !k.beginBurst(now) || b.feedback != (seen > 0) {
				t.Fatal("setup", seen, b)
			}
			k.snd_una += tc.advanced
			k.rcv_nxt += tc.reverse
			k.pendingSince = now + tc.age
			if seen == 0 {
				b.limit = 128
			}
			if k.recoveringBurst(k.pendingSince) == tc.escape || tc.escape && *b != (burstRecovery{}) {
				t.Fatal(tc, seen, b)
			}
		}
	}
}
func TestDelayedShortTrain(t *testing.T) {
	k := burstSender()
	b := &k.burst
	b.refill = ^uint32(140)
	b.baseRTT = 59
	b.base -= 74
	b.recvBase = k.rcv_nxt - 157
	k.pendingSince = b.refill + 177
	k.rx_srtt = 73
	k.interval = 30
	if !k.beginBurst(b.refill+190) || b.follow || b.limit != 146 {
		t.Fatal("estimate", b)
	}
	k.snd_una += 96
	k.rcv_nxt = b.recvBase + 349
	k.pendingSince = b.sampleUntil + 133
	if !k.recoveringBurst(k.pendingSince) || b.limit != 146 {
		t.Fatal("boost", b)
	}
}
func TestLongSecondBatch(t *testing.T) {
	for _, tc := range []struct{ sent, recv, age, want uint32 }{
		{230, 271, 324, 690}, {230, 271, 345, 690}, {230, 271, 346, 200}, {223, 0, 330, 200}, {329, 356, 310, 896},
	} {
		k := burstSender()
		b := &k.burst
		b.baseRTT = 95
		b.base -= tc.sent
		b.recvBase = k.rcv_nxt - tc.recv
		b.refill = 100
		k.rx_srtt = 100
		k.interval = 30
		k.pendingSince = 380
		if !k.beginBurst(b.refill+tc.age) || b.limit != tc.want {
			t.Fatal(tc, b)
		}
	}
}

func TestSplitFlightUnsentTail(t *testing.T) {
	k := burstSender()
	b := &k.burst
	b.base -= 220
	b.baseRTT = 95
	b.refill = 100
	k.pendingSince = 320
	b.recvBase = k.rcv_nxt - 243
	for j := uint32(620); j < 1024; j++ {
		k.snd_buf.at(j).xmit = 0
	}
	for j := uint32(128); j < 488; j++ {
		k.parse_ack(k.snd_una + j)
	}
	if n, acks := k.sentSample(); n != 620 || acks != 360 || k.beginBurst(365) || b.feedback {
		t.Fatal(n, acks, b)
	}
}
func TestReopenDiscardsFlight(t *testing.T) {
	k := burstSender()
	buf := make([]byte, IKCP_OVERHEAD)
	for _, w := range []uint16{0, 1024} {
		seg := segment{conv: k.conv, cmd: IKCP_CMD_WINS, wnd: w, una: k.snd_una}
		seg.encode(buf)
		if k.Input(buf, IKCP_PACKET_REGULAR, false) != 0 || k.rmt_wnd != uint32(w) {
			t.Fatal(w)
		}
	}
	if k.burst.armed || k.burst.feedback || k.burst.limit != 0 {
		t.Fatal(k.burst)
	}
}

func TestLongFlightWithGaps(t *testing.T) {
	for _, tc := range []struct{ rtt, reverse, selective, ooo, age, want uint32 }{
		{165, 175, 256, 212, 470, 896}, {165, 175, 253, 212, 470, 340},
		{165, 175, 256, 208, 470, 340}, {165, 175, 256, 212, 661, 340},
		{165, 0, 256, 400, 470, 340}, {124, 175, 256, 212, 470, 340},
		{165, 175, 512, 212, 470, 340}, {165, 175, 256, 212, 329, 340},
	} {
		k := burstSender()
		b := &k.burst
		b.refill = ^uint32(91)
		b.baseRTT = tc.rtt
		b.base -= 130
		b.recvBase = k.rcv_nxt - tc.reverse
		k.rx_srtt = 170
		k.pendingSince = b.refill + tc.age - 12
		for j := uint32(0); j < tc.selective; j++ {
			k.parse_ack(k.snd_una + 400 + j)
		}
		for j := uint32(1); j <= tc.ooo; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		if !k.beginBurst(b.refill+tc.age) || b.limit != tc.want {
			t.Fatal(tc, b)
		}
	}
}

func TestDenseDelayedBatch(t *testing.T) {
	for _, tc := range []struct {
		acks, ooo, age uint32
		ok             bool
	}{
		{256, 212, 458, true}, {253, 212, 458, false}, {256, 208, 458, false},
		{512, 212, 458, false}, {256, 212, 189, true}, {256, 212, 193, true},
	} {
		k := burstSender()
		b := &k.burst
		b.refill = ^uint32(91)
		b.baseRTT = 165
		b.base -= 130
		b.recvBase = k.rcv_nxt - 175
		k.rx_srtt = 170
		k.pendingSince = b.refill + tc.age
		for j := uint32(0); j < tc.acks; j++ {
			k.parse_ack(k.snd_una + 128 + j)
		}
		for j := uint32(1); j <= tc.ooo; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		if !k.denseBurst() || k.beginBurst(b.refill+470) != tc.ok || b.feedback != tc.ok ||
			tc.ok && b.limit != 896 {
			t.Fatal(tc, b)
		}
	}
}

func TestReorderedRepair(t *testing.T) {
	for _, n := range []uint32{95, 96} {
		k := burstSender()
		for j := uint32(1); j <= n; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		now := currentMs()
		for i := uint32(0); i < 1024; i++ {
			k.snd_buf.at(i).resendts = now + 5000
		}
		k.parse_fastack(k.snd_una+80, 0)
		k.parse_fastack(k.snd_una+60, 0)
		k.snd_buf.at(52).resendts = now - 1
		k.snd_buf.at(91).resendts = now - 1
		k.batchRepairs = true
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_buf.at(31).xmit != 2 || k.snd_buf.at(52).xmit != 2 || k.snd_buf.at(91).xmit != 2 {
			t.Fatal("head or deadline")
		}
		if n == 95 {
			if k.snd_buf.at(79).xmit != 2 {
				t.Fatal("normal")
			}
			continue
		}
		if !k.pendingRepairs || k.snd_buf.at(32).xmit != 1 || k.snd_buf.at(32).fastack != 2 || k.snd_buf.at(79).fastack != 1 {
			t.Fatal("deferred")
		}
		k.parse_ack(k.snd_una + 32)
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_buf.at(32).xmit != 1 || k.snd_buf.at(33).xmit != 2 {
			t.Fatal("second batch")
		}
		k.flush(IKCP_FLUSH_FULL)
		if k.snd_buf.at(79).xmit != 2 {
			t.Fatal("tail")
		}
	}
}
func TestReorderedFlightGuards(t *testing.T) {
	for _, alter := range []func(*KCP){
		func(k *KCP) { k.peerBurst = false }, func(k *KCP) { k.snd_wnd = 512 }, func(k *KCP) { k.rcv_wnd = 512 },
		func(k *KCP) { k.rmt_wnd = 0 }, func(k *KCP) { k.stream = 0 }, func(k *KCP) { k.nocwnd = 0 },
		func(k *KCP) { k.reorderWait = 1 }, func(k *KCP) { k.paceRate = 1 }, func(k *KCP) { k.rx_srtt = 75 }, func(k *KCP) { k.closing = true },
		func(k *KCP) { k.fastresend = 3 }, func(k *KCP) { k.rx_srtt = 0 }, func(k *KCP) { k.burst.limit = 16 },
	} {
		k := burstSender()
		for j := uint32(1); j <= 96; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		if !k.reorderedFlight() {
			t.Fatal("setup")
		}
		alter(k)
		if k.reorderedFlight() {
			t.Fatal("ineligible flow")
		}
	}
}

func TestDelayedBatchMonotone(t *testing.T) {
	for _, seen := range []uint32{226, 227, 228} {
		k := burstSender()
		b := &k.burst
		b.refill = ^uint32(91)
		b.baseRTT = 165
		b.base -= seen
		b.recvBase = k.rcv_nxt - seen
		k.rx_srtt = 170
		k.pendingSince = b.refill + 458
		for j := uint32(0); j < 256; j++ {
			k.parse_ack(k.snd_una + 128 + j)
		}
		for j := uint32(1); j <= 212; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		if !k.beginBurst(b.refill+470) || b.limit != 896 {
			t.Fatal(seen, b)
		}
	}
}

func TestLastACKRepairs(t *testing.T) {
	for _, mode := range []string{"timer", "close", "direct", "cancel"} {
		k := burstSender()
		s := &UDPSession{kcp: k, die: make(chan struct{}), chPostProcessing: make(chan sendRequest)}
		for j := uint32(1); j <= 96; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		now := currentMs()
		for i := uint32(0); i < 1024; i++ {
			k.snd_buf.at(i).resendts = now + 5000
			k.snd_buf.at(i).ts = now
		}
		pkt := make([]byte, 2*IKCP_OVERHEAD)
		for i := 0; i < 2; i++ {
			a := segment{conv: k.conv, cmd: IKCP_CMD_ACK, frg: burstAckTag, ts: now, sn: k.snd_una + 80 + uint32(i), wnd: 1024, una: k.snd_una}
			a.encode(pkt[i*IKCP_OVERHEAD:])
		}
		if mode == "direct" {
			if k.Input(pkt, IKCP_PACKET_REGULAR, false) != 0 || k.pendingRepairs || k.snd_buf.at(79).xmit != 2 {
				t.Fatal(mode)
			}
			continue
		}
		s.mu.Lock()
		ret := s.sessionInput(pkt, IKCP_PACKET_REGULAR)
		ok := ret == 0 && s.repairScheduled && k.pendingRepairs && !k.batchRepairs && k.snd_buf.at(79).xmit == 1
		if mode == "cancel" {
			k.parse_ack(k.snd_una + 79)
		}
		s.mu.Unlock()
		if !ok {
			t.Fatal(mode, "not scheduled")
		}
		if mode == "close" {
			atomic.AddUint64(&DefaultSnmp.CurrEstab, 1)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			drained := k.snd_buf.at(79).xmit == 2 && !k.pendingRepairs
			s.mu.Unlock()
			if !drained {
				t.Fatal("incomplete close")
			}
		}
		want := uint32(2)
		if mode == "cancel" {
			want = 1
		}
		deadline := time.Now().Add(time.Second)
		for {
			s.mu.Lock()
			done := !s.repairScheduled
			ok := !k.pendingRepairs && k.snd_buf.at(78).xmit == 2 && k.snd_buf.at(79).xmit == want
			s.mu.Unlock()
			if done {
				if !ok {
					t.Fatal(mode, "tail")
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal(mode, "timer")
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestDuplexCeilingProbe(t *testing.T) {
	for _, x := range []struct {
		rtt, recv, lag, wnd uint32
		hold                bool
	}{
		{165, 1024, 71, 1024, true}, {124, 1024, 71, 1024, false}, {221, 2048, 71, 1024, false},
		{165, 1023, 71, 1024, false}, {165, 1024, 166, 1024, false}, {165, 2048, 71, 2048, false},
	} {
		k := burstSender()
		now := uint32(77)
		k.rcv_wnd = x.wnd
		k.rx_srtt = int32(x.rtt)
		k.pendingSince = now - x.lag
		k.burst = burstRecovery{feedback: true, limit: 1008, baseRTT: x.rtt, started: now - 1400,
			sampleUntil: now - 500, nextProbe: now, until: now + 3200, refill: now - 2, credit: 750,
			base: k.snd_una - 4000, recvBase: k.rcv_nxt - x.recv}
		if k.recoveringBurst(now) != x.hold {
			t.Fatal(x, k.burst)
		}
		if !x.hold {
			continue
		}
		b := &k.burst
		if b.limit != 1024 || !b.feedback || b.credit != 750 || b.until != now+3200 || b.nextProbe <= now {
			t.Fatal("ceiling", b)
		}
		k.snd_una += 128
		k.pendingSince = b.nextProbe
		if !k.recoveringBurst(b.nextProbe) || b.limit >= 1024 {
			t.Fatal("backoff", b)
		}
		if k.recoveringBurst(now+3200) || *b != (burstRecovery{}) {
			t.Fatal("expiry", b)
		}
	}
}
func TestMirroredShortACKs(t *testing.T) {
	for _, x := range []struct {
		s, r, rtt, wnd uint32
		ok             bool
	}{
		{62, 33, 55, 1024, true}, {71, 47, 55, 1024, true}, {72, 47, 55, 1024, false},
		{62, 23, 55, 1024, false}, {62, 48, 55, 1024, false}, {62, 33, 75, 1024, false}, {62, 33, 55, 2048, false},
	} {
		k := burstSender()
		k.rcv_wnd = x.wnd
		b := &k.burst
		b.refill = currentMs() - 100
		b.baseRTT = x.rtt
		b.base -= x.s
		b.recvBase = k.rcv_nxt - x.r
		k.pendingSince = b.refill + 65
		k.parse_fastack(k.snd_una+810, 0)
		if (k.snd_buf.at(64).fastack == 0) != x.ok || k.snd_buf.at(63).fastack != 1 {
			t.Fatal(x, b)
		}
	}
}
func TestTimelySecondBatch(t *testing.T) {
	for _, x := range []struct {
		rtt, age, wnd uint32
		ok            bool
	}{
		{85, 285, 1024, true}, {85, 286, 1024, false}, {79, 225, 1024, false}, {85, 210, 2048, false},
	} {
		k := burstSender()
		b := &k.burst
		k.rcv_wnd = x.wnd
		k.interval = 30
		b.refill = ^uint32(145)
		b.baseRTT = x.rtt
		b.base -= 144
		b.recvBase = k.rcv_nxt - 194
		k.rx_srtt = 90
		k.pendingSince = b.refill + x.age - 8
		for j := uint32(128); j < 384; j++ {
			k.parse_ack(k.snd_una + j)
		}
		for j := uint32(1); j <= 210; j++ {
			k.parse_data(segment{sn: k.rcv_nxt + j})
		}
		if k.beginBurst(b.refill+x.age) != x.ok || x.ok && b.limit != 540 {
			t.Fatal(x, b)
		}
	}
}

func TestRenewCeiling(t *testing.T) {
	now := ^uint32(275)
	k := burstSender()
	k.pendingSince = now - 40
	k.rx_srtt = 165
	k.rx_rto = 200
	k.burst = burstRecovery{feedback: true, limit: 1024, baseRTT: 165, started: now - 15800,
		sampleUntil: now - 500, nextProbe: now, until: now + 200, refill: now - 2, credit: 750,
		base: k.snd_una - 3400, recvBase: k.rcv_nxt - 1024}
	b := &k.burst
	if !k.recoveringBurst(now) || b.until != now+1500 || b.recvBase != k.rcv_nxt || b.credit != 750 {
		t.Fatal("renew", b)
	}
	if !k.recoveringBurst(now + 210) {
		t.Fatal("expired early")
	}
	k.snd_una += 3400
	k.pendingSince = b.nextProbe
	if k.recoveringBurst(b.nextProbe) || *b != (burstRecovery{}) {
		t.Fatal("reverse stalled", b)
	}
}
func TestEarlyCredit(t *testing.T) {
	for _, x := range []struct {
		seen, recv, depth uint32
		ok                bool
	}{
		{24, 24, 0, true}, {33, 62, 0, true}, {23, 24, 0, false}, {42, 0, 0, false},
		{32, 48, 97, false}, {40, 72, 0, false},
	} {
		k := burstSender()
		now := currentMs()
		b := &k.burst
		b.refill = now - 110
		b.baseRTT = 55
		b.base -= x.seen
		b.recvBase = k.rcv_nxt - x.recv
		k.pendingSince = now - 34
		for j := uint32(0); j < 1024; j++ {
			k.snd_buf.at(j).resendts = now + 1000
		}
		for j := uint32(0); j < x.depth; j++ {
			k.parse_ack(k.snd_una + 128 + j)
		}
		k.parse_fastack(k.snd_una+92, 0)
		k.parse_fastack(k.snd_una+92, 0)
		k.flush(IKCP_FLUSH_FULL)
		if b.feedback != x.ok || b.armed == x.ok || k.snd_buf.at(31).xmit != 2 || (k.snd_buf.at(32).xmit == 1) != x.ok {
			t.Fatal(x, b)
		}
	}
}
func TestDeepFlight(t *testing.T) {
	k := burstSender()
	k.rx_srtt = 92
	for j := uint32(1); j <= 192; j++ {
		if k.reorderedFlight() {
			t.Fatal("shallow", j)
		}
		k.parse_data(segment{sn: k.rcv_nxt + j})
	}
	if !k.reorderedFlight() {
		t.Fatal("deep")
	}
	k.rx_srtt = 125
	if k.reorderedFlight() {
		t.Fatal("long")
	}
	k.rx_srtt = 92
	k.burst.armed = false
	if k.reorderedFlight() {
		t.Fatal("disarmed")
	}
}

func partialRepairSender(now uint32) *KCP {
	k := burstSender()
	k.rx_srtt = 95
	k.rx_rto = 250
	k.interval = 30
	b := &k.burst
	b.baseRTT = 90
	b.refill = now - 155
	b.base = k.snd_una - 112
	b.recvBase = k.rcv_nxt - 138
	k.pendingSince = now - 19
	return k
}
func TestPartialRepairGuards(t *testing.T) {
	now := uint32(48)
	for i, change := range []func(*KCP){
		func(k *KCP) { k.burst.baseRTT = 79 }, func(k *KCP) { k.burst.baseRTT = 125 },
		func(k *KCP) { k.burst.refill = now - 301 }, func(k *KCP) { k.burst.refill = now - 89 },
		func(k *KCP) { k.pendingSince = now - 91 }, func(k *KCP) { k.pendingSince = now + 1 },
		func(k *KCP) { k.burst.base = k.snd_una - 95 }, func(k *KCP) { k.burst.recvBase = k.rcv_nxt },
		func(k *KCP) { k.burst.recvBase = k.rcv_nxt - 384 }, func(k *KCP) { k.rcv_wnd = 2048 },
		func(k *KCP) { k.snd_wnd = 512 }, func(k *KCP) { k.rmt_wnd = 0 },
		func(k *KCP) { k.peerBurst = false }, func(k *KCP) { k.paceRate = 1 },
		func(k *KCP) { k.closing = true }, func(k *KCP) { k.burst.rechecked = true },
		func(k *KCP) { k.burst.armed = false }, func(k *KCP) { k.stream = 0 },
		func(k *KCP) { k.rx_srtt = 201 }, func(k *KCP) { k.rx_rto = 801 },
		func(k *KCP) { k.snd_buf.at(767).xmit = 0 },
		func(k *KCP) {
			for i := uint32(1); i <= 342; i++ {
				k.parse_ack(k.snd_una + i)
			}
		},
		func(k *KCP) {
			for i := uint32(1); i <= 374; i++ {
				k.parse_data(segment{sn: k.rcv_nxt + i})
			}
		},
	} {
		k := partialRepairSender(now)
		change(k)
		before := k.burst
		if k.earlyCredit(now) || before != k.burst {
			t.Fatal("guard", i, k.burst)
		}
	}
	k := partialRepairSender(now)
	if !k.earlyCredit(now) || k.burst.limit != 665 || k.burst.armed || !k.burst.feedback || k.burst.credit != 0 {
		t.Fatal("start", k.burst)
	}
	if k.earlyCredit(now+1) || k.recoveringBurst(now+16000) {
		t.Fatal("rearm or expiry", k.burst)
	}
}
func TestPartialRepairFlush(t *testing.T) {
	now := currentMs()
	k := partialRepairSender(now)
	for i := uint32(0); i < 1024; i++ {
		k.snd_buf.at(i).resendts = now + 1000
	}
	k.parse_fastack(k.snd_una+900, 0)
	k.parse_fastack(k.snd_una+900, 0)
	k.flush(IKCP_FLUSH_FULL)
	if !k.burst.feedback || k.snd_buf.at(31).xmit != 2 || k.snd_buf.at(32).xmit != 1 || k.snd_buf.at(32).fastack != 2 {
		t.Fatal("credit", k.burst)
	}
	k.snd_una += 650
	k.rcv_nxt += 768
	if k.recoveringBurst(k.burst.started + 100) {
		t.Fatal("reordered flight")
	}
}

func TestTailDelivery(t *testing.T) {
	for _, x := range []struct {
		seen, reverse, arrived, selective, far, rtt, age uint32
		ok                                               bool
	}{
		{96, 0, 0, 1, 512, 90, 151, true}, {95, 0, 0, 1, 512, 90, 151, false},
		{128, 8, 0, 1, 511, 90, 151, false}, {128, 8, 0, 1, 900, 90, 151, true},
		{128, 9, 0, 1, 900, 90, 151, false}, {128, 9, 87, 1, 900, 90, 151, true},
		{48, 100, 0, 48, 900, 90, 120, true}, {48, 100, 0, 47, 900, 90, 120, false},
		{7, 120, 0, 90, 900, 90, 120, false}, {110, 33, 64, 12, 900, 90, 120, true},
		{112, 100, 0, 1, 900, 79, 120, true}, {112, 100, 0, 1, 900, 74, 120, false},
		{112, 100, 0, 1, 900, 90, 78, true}, {112, 100, 0, 1, 900, 90, 77, false},
		{256, 0, 0, 1, 900, 90, 120, false}, {128, 0, 0, 1, 900, 125, 154, false},
	} {
		now := uint32(14)
		k := partialRepairSender(now)
		b := &k.burst
		b.baseRTT = x.rtt
		b.base = k.snd_una - x.seen
		b.recvBase = k.rcv_nxt - x.reverse
		b.refill = now - x.age
		for i := uint32(0); i < x.selective; i++ {
			k.parse_ack(k.snd_una + x.far - i)
		}
		for i := uint32(1); i <= x.arrived; i++ {
			k.parse_data(segment{sn: k.rcv_nxt + i})
		}
		if k.earlyCredit(now) != x.ok || x.ok && b.limit != 665 {
			t.Fatal(x, b)
		}
	}
}
func TestUnsentTail(t *testing.T) {
	k := partialRepairSender(41)
	k.burst.recvBase = k.rcv_nxt
	k.snd_buf.at(800).xmit = 0
	k.parse_ack(k.snd_una + 900)
	if k.earlyCredit(41) {
		t.Fatal("ignored transmission boundary")
	}
}

// A coalesced initial RTT sample can straddle the medium-path cutoff.
// Require a timely cumulative ACK as well as actual delivery at the tail.
func TestRepairCrossingSample(t *testing.T) {
	for _, x := range []struct {
		base, age, lag, back, tail uint32
		srtt                       int32
		ok                         bool
	}{
		{137, 117, 16, 143, 700, 119, true},
		{127, 118, 0, 0, 700, 114, true},
		{125, 118, 0, 0, 512, 114, true},
		{137, 117, 16, 143, 511, 119, false},
		{137, 117, 16, 143, 700, 125, false},
		{137, 117, 16, 143, 700, 79, false},
		{137, 117, 43, 143, 700, 119, false},
		{137, 136, 11, 143, 700, 119, false},
		{155, 117, 16, 143, 700, 119, false},
		{150, 170, 0, 143, 700, 151, false},
		{137, 105, 4, 143, 700, 119, false},
	} {
		now := uint32(7)
		k := partialRepairSender(now)
		k.burst.baseRTT = x.base
		k.burst.refill = now - x.age
		k.burst.recvBase = k.rcv_nxt - x.back
		k.pendingSince = now - x.lag
		k.rx_srtt = x.srtt
		k.parse_ack(k.snd_una + x.tail)
		before := k.burst
		if k.earlyCredit(now) != x.ok || (!x.ok && before != k.burst) {
			t.Errorf("crossing %+v state %+v", x, k.burst)
		} else if x.ok && (!k.burst.feedback || k.burst.armed || k.burst.credit != 0 || k.burst.limit >= 1024) {
			t.Errorf("unsafe admission %+v", k.burst)
		}
	}
}

func TestRepairWindowKeepsDueRetry(t *testing.T) {
	now := currentMs()
	k := partialRepairSender(now)
	for i := uint32(0); i < 1024; i++ {
		k.snd_buf.at(i).resendts = now + 1000
	}
	for i := uint32(1); i <= 192; i++ {
		k.parse_data(segment{sn: k.rcv_nxt + i})
	}
	k.parse_fastack(k.snd_una+900, 0)
	k.parse_fastack(k.snd_una+900, 0)
	due := k.snd_buf.at(52)
	due.fastack = 0
	due.resendts = now - 1
	k.batchRepairs = true
	k.flush(IKCP_FLUSH_FULL)
	if due.xmit != 2 || !k.pendingRepairs || k.burst.feedback || !k.burst.armed ||
		k.snd_buf.at(31).xmit != 2 || k.snd_buf.at(32).xmit != 1 {
		t.Fatalf("due=%d pending=%t feedback=%t", due.xmit, k.pendingRepairs, k.burst.feedback)
	}
	// A late ACK can now cancel a repair before the deferred flush.
	k.parse_ack(k.snd_una + 32)
	k.batchRepairs = false
	k.flush(IKCP_FLUSH_FULL)
	if k.pendingRepairs || k.snd_buf.at(32).xmit != 1 || k.snd_buf.at(33).xmit != 2 {
		t.Fatal("deferred flush ignored the ACK or failed to retry the next hole")
	}
}

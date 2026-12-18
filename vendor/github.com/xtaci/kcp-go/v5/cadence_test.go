package kcp

import "testing"

func TestLongRepairFirstTrain(t *testing.T) {
	for _, tc := range []struct {
		seen, back, rtt, age, lag, depth, selective, sent uint32
		want                                              bool
	}{
		{129, 134, 157, 183, 0, 109, 17, 900, true},
		{134, 142, 158, 185, 0, 65, 57, 1005, true},
		{187, 225, 153, 193, 5, 227, 39, 953, true},
		{136, 137, 157, 205, 0, 142, 17, 984, true},
		{135, 0, 152, 181, 0, 0, 58, 895, false},
		{135, 129, 152, 181, 0, 0, 58, 767, false},
		{135, 129, 152, 181, 0, 257, 58, 895, false},
		{135, 129, 152, 181, 0, 73, 224, 895, false},
		{135, 129, 152, 181, 90, 73, 58, 895, false},
		{135, 129, 152, 325, 0, 73, 58, 895, false},
		{135, 129, 152, 114, 0, 73, 58, 895, false},
		{135, 129, 201, 215, 0, 73, 58, 895, false},
		{135, 129, 152, 181, 0, 73, 0, 895, false},
		{135, 129, 152, 181, 0, 73, 7, 895, false},
		{135, 129, 152, 181, 0, 73, 8, 895, true},
	} {
		now := uint32(23)
		k := partialRepairSender(now)
		k.burst.baseRTT = tc.rtt
		k.burst.base = k.snd_una - tc.seen
		k.burst.recvBase = k.rcv_nxt - tc.back
		k.burst.refill = now - tc.age
		k.rx_srtt = 165
		k.pendingSince = now - tc.lag
		for i := uint32(1); i <= tc.depth; i++ {
			k.parse_data(segment{sn: k.rcv_nxt + i})
		}
		for i := uint32(0); i < tc.selective; i++ {
			k.parse_ack(k.snd_una + 128 + i)
		}
		if tc.sent < 1024 {
			k.snd_buf.at(tc.sent).xmit = 0
		}
		prev := k.burst
		if got := k.earlyCredit(now); got != tc.want || !got && k.burst != prev {
			t.Errorf("train %+v, started=%t", tc, got)
		} else if got && (!k.burst.feedback || k.burst.credit != 0 || k.burst.limit != 896 || k.burst.armed) {
			t.Fatal("invalid budget", k.burst)
		}
	}
}

func TestBusyReverseGap(t *testing.T) {
	for _, tc := range []struct {
		back, lag, start uint32
		want             bool
	}{
		{922, 0, 1024, true}, {797, 1, 1024, true}, {511, 0, 1024, false},
		{0, 0, 1024, false}, {922, 176, 1024, false}, {922, 0, 1008, false},
	} {
		now := ^uint32(301)
		k := burstSender()
		k.rx_srtt = 153
		k.rx_rto = 200
		k.pendingSince = now - tc.lag
		k.burst = burstRecovery{base: k.snd_una - 2187, recvBase: k.rcv_nxt - tc.back, baseRTT: 175, limit: tc.start,
			feedback: true, nextProbe: now, sampleUntil: now - 500, started: now - 2208, until: now + 6000, credit: 500, refill: now - 1}
		if k.recoveringBurst(now) != tc.want {
			t.Errorf("gap %+v state %+v", tc, k.burst)
			continue
		}
		if !tc.want {
			continue
		}
		if k.burst.limit != 1024 || k.burst.until != now+6000 || k.burst.credit != 500 {
			t.Fatal("burst released or lease extended", k.burst)
		}
		k.snd_una += 2300
		k.pendingSince = k.burst.nextProbe
		if k.recoveringBurst(k.burst.nextProbe) {
			t.Fatal("two incomplete windows")
		}
	}
}

func TestReverseGapExpiry(t *testing.T) {
	now := uint32(3000)
	k := burstSender()
	k.rx_srtt = 153
	k.rx_rto = 200
	k.pendingSince = now
	k.burst = burstRecovery{base: k.snd_una - 2187, recvBase: k.rcv_nxt - 820, baseRTT: 175, limit: 1024,
		feedback: true, nextProbe: now, sampleUntil: now - 500, started: now - 2208, until: now + 20, credit: 500, refill: now - 1}
	if !k.recoveringBurst(now) || !k.burst.partialWindow {
		t.Fatal("partial window did not wait")
	}
	k.rcv_nxt += 300
	k.pendingSince = now + 20
	if k.recoveringBurst(now+20) || k.burst != (burstRecovery{}) {
		t.Fatal("partial window overrode expiry", k.burst)
	}
}

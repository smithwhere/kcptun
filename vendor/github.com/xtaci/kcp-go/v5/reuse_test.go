package kcp

import (
	"context"
	"encoding/binary"
	"testing"
	"time"
)

func TestReuseEligibility(t *testing.T) {
	k := NewKCP(3, nil)
	if k.needsWindowCheck(60000) {
		t.Fatal("fresh transport probed")
	}
	k.snd_una = 4
	k.pendingSince = ^uint32(12)
	if k.needsWindowCheck(k.pendingSince+99) || !k.needsWindowCheck(k.pendingSince+100) {
		t.Fatal("bad reuse threshold at clock wrap")
	}
	k.rmt_wnd = 0
	if k.needsWindowCheck(60000) {
		t.Fatal("backpressure probed")
	}
	k.rmt_wnd = 1
	k.paceQueued.Store(1)
	if k.needsWindowCheck(60000) {
		t.Fatal("unsent data treated as lost")
	}
}

func TestWindowCheckExchange(t *testing.T) {
	for _, known := range []bool{false, true} {
		var q, reply []byte
		client := NewKCP(7, func(p []byte, n int) { q = append([]byte(nil), p[:n]...) })
		server := NewKCP(7, func(p []byte, n int) { reply = append([]byte(nil), p[:n]...) })
		client.snd_una, client.snd_nxt = 10, 10
		if known {
			server.rcv_nxt = 10
		}
		probe := &reuseProbe{0x1122334455667788, make(chan uint32, 1)}
		client.reuse = probe
		client.sendWindowCheck(IKCP_CMD_WASK, probe.token)
		if len(q) != IKCP_OVERHEAD || server.Input(q, IKCP_PACKET_REGULAR, false) != 0 || len(reply) != IKCP_OVERHEAD {
			t.Fatal("missing WINS")
		}
		wrong := append([]byte(nil), reply...)
		wrong[12] ^= 1
		client.Input(wrong, IKCP_PACKET_REGULAR, false)
		client.Input(reply, IKCP_PACKET_FEC, false)
		if len(probe.reply) > 0 {
			t.Fatal("wrong tag or recovered control accepted")
		}
		client.Input(reply, IKCP_PACKET_REGULAR, false)
		select {
		case una := <-probe.reply:
			if (una == 10) != known {
				t.Fatal("wrong continuity hint", una)
			}
		default:
			t.Fatal("no response")
		}
		if client.WaitSnd() != 0 || server.WaitSnd() != 0 || client.snd_nxt != 10 || server.snd_nxt != 0 || binary.LittleEndian.Uint32(q[20:]) != 0 {
			t.Fatal("window probe advanced application data")
		}
	}
}

func TestReuseCancellationAndProgress(t *testing.T) {
	for _, mode := range []string{"cancel", "progress", "close", "reset", "stock"} {
		t.Run(mode, func(t *testing.T) {
			sent := make(chan struct{}, 2)
			k := NewKCP(7, func([]byte, int) { sent <- struct{}{} })
			k.snd_una, k.snd_nxt = 10, 10
			k.pendingSince = currentMs() - 2000
			s := &UDPSession{kcp: k, die: make(chan struct{})}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan bool, 1)
			go func() { done <- s.PeerMissing(ctx, 0) }()
			select {
			case <-sent:
			case <-time.After(time.Second):
				t.Fatal("no probe")
			}
			s.mu.Lock()
			switch mode {
			case "cancel":
				cancel()
			case "progress":
				k.snd_una++
				k.reuse.reply <- 0
			case "close":
				close(s.die)
			case "reset":
				k.reuse.reply <- 0
			case "stock":
				k.answerWindowCheck(0, 0, 0, 10)
			}
			s.mu.Unlock()
			select {
			case got := <-done:
				if got != (mode == "reset") || k.reuse != nil {
					t.Fatal("bad result or retained waiter", got)
				}
			case <-time.After(time.Second):
				t.Fatal("hung probe")
			}
		})
	}
}

func TestUnknownSourceAndPortReversion(t *testing.T) {
	for _, fec := range []bool{false, true} {
		l, err := ListenWithOptions("127.0.0.1:0", nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		addr := pendingPeer(t)
		send := func(seg segment) {
			off := 0
			if fec {
				off = fecHeaderSizePlus2
			}
			p := make([]byte, off+IKCP_OVERHEAD+len(seg.data))
			if fec {
				binary.LittleEndian.PutUint16(p[4:], typeData)
				binary.LittleEndian.PutUint16(p[6:], uint16(len(p)-fecHeaderSize))
			}
			copy(seg.encode(p[off:]), seg.data)
			l.packetInput(p, addr)
		}
		v := segment{conv: 10, sn: 3, una: 2, cmd: IKCP_CMD_PUSH, wnd: 16, data: []byte("x")}
		send(v)
		if len(l.chAccepts) != 0 {
			t.Fatal("orphan created a session")
		}
		v.una = 0
		send(v)
		if len(l.chAccepts) != 1 {
			t.Fatal("reordered first flight dropped")
		}
		active := <-l.chAccepts
		defer active.Close()
		send(segment{conv: 11, cmd: IKCP_CMD_WASK, frg: reuseTag, ts: 7, una: 3})
		send(segment{conv: 11, cmd: IKCP_CMD_PUSH, una: 3})
		l.sessionLock.RLock()
		same := l.sessions[addr.String()] == active
		l.sessionLock.RUnlock()
		if active.isClosed() || !same || len(l.chAccepts) != 0 {
			t.Fatal("probe evicted another conversation")
		}
	}
}

func TestProbeDoesNotAdvertiseWindowOrAcknowledge(t *testing.T) {
	k := NewKCP(55, func([]byte, int) {})
	k.NoDelay(1, 10, 2, 1)
	k.Send([]byte("in flight"))
	k.flush(IKCP_FLUSH_FULL)
	if k.WaitSnd() != 1 || k.snd_nxt != 1 {
		t.Fatal("missing test segment")
	}
	window := k.rmt_wnd
	p := make([]byte, IKCP_OVERHEAD)
	for _, cmd := range []byte{IKCP_CMD_WINS, IKCP_CMD_WASK} {
		seg := segment{conv: 55, cmd: cmd, frg: reuseTag, una: 1, wnd: 0}
		seg.encode(p)
		if k.Input(p, IKCP_PACKET_REGULAR, false) != 0 || k.rmt_wnd != window || k.WaitSnd() != 1 || k.snd_una != 0 {
			t.Fatal("advisory changed flow control or data progress")
		}
	}
}

func TestShortCheckBudget(t *testing.T) {
	k := NewKCP(77, nil)
	const budget = 5 * time.Millisecond
	k.snd_una = 2
	k.pendingSince = 12
	if k.fitsCheckBudget(14, budget) || !k.fitsCheckBudget(20, budget) {
		t.Fatal("wrong progress threshold")
	}
	k.rx_srtt = 40
	if k.fitsCheckBudget(200, budget) {
		t.Fatal("would delay a long path")
	}
	k.rx_srtt = 1
	k.lastWindowCheck = time.Now()
	if k.fitsCheckBudget(200, budget) {
		t.Fatal("repeated probe in burst")
	}
	k.lastWindowCheck = time.Time{}
	k.rmt_wnd = 0
	if k.fitsCheckBudget(200, budget) {
		t.Fatal("probed during backpressure")
	}
	k.rmt_wnd = 32
	k.Send([]byte("queued"))
	if k.fitsCheckBudget(200, budget) {
		t.Fatal("checked a busy sender")
	}
}

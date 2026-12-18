package kcp

import "testing"

func wrappedSender() *KCP {
	k := NewKCP(13, func([]byte, int) {})
	k.NoDelay(0, 30, 2, 1)
	k.stream = 1
	k.snd_wnd, k.rmt_wnd = 1024, 1024
	k.snd_buf = NewRingBuffer[segment](300)
	for i := 0; i < 250; i++ {
		k.snd_buf.Push(segment{})
		k.snd_buf.Pop()
	}
	k.snd_una = ^uint32(41)
	k.snd_nxt = k.snd_una + 256
	for i := uint32(0); i < 256; i++ {
		k.snd_buf.Push(segment{sn: k.snd_una + i, xmit: 1, cmd: IKCP_CMD_PUSH, conv: 13, rto: 200, resendts: currentMs() - 1})
	}
	return k
}

func TestFastAckWrappedPrefix(t *testing.T) {
	k := wrappedSender()
	k.parse_ack(k.snd_una + 4)
	k.snd_buf.at(3).ts = 11
	k.snd_buf.at(7).fastack = ^uint32(0)
	for i := 0; i < 2; i++ {
		k.parse_fastack(k.snd_una+120, 10)
	}
	for i := uint32(0); i < 256; i++ {
		want := uint32(2)
		if i == 3 || i == 4 || i >= 120 {
			want = 0
		}
		if i == 7 {
			want = ^uint32(0)
		}
		if k.snd_buf.at(i).fastack != want {
			t.Fatalf("ack counter at %d", i)
		}
	}
}

func TestFlushWrappedPrefix(t *testing.T) {
	k := wrappedSender()
	k.parse_ack(k.snd_una + 42)
	k.parse_ack(k.snd_una + 249)
	k.flush(IKCP_FLUSH_FULL)
	for i := uint32(0); i < 256; i++ {
		seg := k.snd_buf.at(i)
		if seg.sn != k.snd_una+i || (seg.xmit == 1) != (i == 42 || i == 249) || seg.xmit > 2 {
			t.Fatalf("wrong retry at slot %d: sn=%d attempts=%d", i, seg.sn, seg.xmit)
		}
	}
}

func TestWrappedCumulativeAck(t *testing.T) {
	for _, n := range []uint32{0, 1, 49, 50, 51, 128, 255, 256, 257} {
		k := wrappedSender()
		start := k.snd_una
		k.parse_ack(start + 51)
		if k.parse_una(start-1) != 0 {
			t.Fatal("old cumulative ACK")
		}
		removed := min(n, 256)
		if k.parse_una(start+n) != int(removed) {
			t.Fatal("removed", n)
		}
		k.shrink_buf()
		if k.snd_una != start+removed || k.snd_buf.Len() != int(256-removed) {
			t.Fatal("progress", n)
		}
		if k.parse_una(start+n) != 0 {
			t.Fatal("duplicate")
		}
		for j := removed; j < 256; j++ {
			seg := k.snd_buf.at(j - removed)
			if seg.sn != start+j || (seg.acked != 0) != (j == 51) {
				t.Fatal("changed live slot", j)
			}
		}
		for i := uint32(0); i < removed; i++ {
			if seg := k.snd_buf.elements[(250+i)%300]; seg.xmit != 0 || seg.data != nil || seg.queued != nil {
				t.Fatal("uncleared slot", i)
			}
		}
		k.snd_buf.Push(segment{sn: k.snd_nxt})
		if k.snd_buf.at(256-removed).sn != start+256 {
			t.Fatal("reuse")
		}
	}
}
func TestFastAckSplitThreshold(t *testing.T) {
	for _, n := range []uint32{0, 1, 49, 50, 51, 80, 255, 256} {
		k := wrappedSender()
		k.fastresend = 2
		k.snd_buf.at(7).fastack = 0xffffffff
		k.snd_buf.at(50).ts = 2
		k.parse_ack(k.snd_una + 43)
		sn := k.snd_una + n
		if k.parse_fastack(sn, 1) != 0 || (k.parse_fastack(sn, 1) != 0) != (n > 0 && n < 256) {
			t.Fatal("threshold", n)
		}
		for i := uint32(0); i < 256; i++ {
			want := uint32(0)
			if n < 256 && i < n && i != 43 && i != 50 {
				want = 2
			}
			if i == 7 {
				want = 0xffffffff
			}
			if k.snd_buf.at(i).fastack != want {
				t.Fatal("prefix", n, i)
			}
		}
	}
}

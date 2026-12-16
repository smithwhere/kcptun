package kcp

import (
	"bytes"
	"math"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// Use a real interleaved FEC pair and let the KCP timer run between
// the first data after a loss and the arrival of the repair shards.
func TestInterleavedBurstWait(t *testing.T) {
	packets := interleavedPackets(t)
	for _, tc := range []struct {
		name    string
		width   int
		srtt    int32
		elapsed uint32
		wait    bool
	}{
		{"isolated", 1, 40, 4, false},
		{"one group", 3, 40, 4, false},
		{"two groups", 5, 40, 4, true},
		{"both at capacity", 6, 40, 4, true},
		{"unrecoverable", 7, 40, 4, false},
		{"quarter RTT", 5, 16, 4, false},
		{"deadline", 5, 40, 10, false},
		{"hard cap", 5, 120, 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := 0
				k := NewKCP(1, func([]byte, int) { sent++ })
				s := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
				s.SetNoDelay(1, 10, 2, 1)
				s.EnableAdaptiveSend(128<<10, 1350, true, true)
				k.rx_srtt = tc.srtt
				for _, p := range packets[:4] {
					s.kcpInput(p)
				}
				k.flush(IKCP_FLUSH_FULL)
				sent = 0
				s.kcpInput(packets[4+tc.width])
				time.Sleep(time.Duration(tc.elapsed) * time.Millisecond)
				next := k.flush(IKCP_FLUSH_FULL)
				if (sent == 0) != tc.wait {
					t.Fatalf("sent %d ACK packets, want hold=%v", sent, tc.wait)
				}
				if tc.wait {
					if next != 10-tc.elapsed {
						t.Fatalf("next update %d ms", next)
					}
					for _, p := range packets[5+tc.width : 26] {
						s.kcpInput(p)
					}
					if k.rcv_nxt != 20 || k.repairPending || len(k.acklist) != 0 || sent != 1 {
						t.Fatalf("repair at %d, pending=%v, ACKs=%d", k.rcv_nxt, k.repairPending, sent)
					}
				}
			})
		})
	}
}

func TestAdaptiveSmallRepairDeadline(t *testing.T) {
	k := NewKCP(1, nil)
	s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
	s.SetWindowSize(128, 512)
	s.SetNoDelay(1, 10, 2, 1)
	s.EnableAdaptiveSend(128<<10, 1350, true, true)
	k.rx_srtt, k.rx_rto = 40, 50
	k.fecAckLimit, k.fecGap = 10, 1
	if k.initialRTO(32) != 57 {
		t.Fatal("ordinary FEC changed the pacing estimate")
	}
	k.fecAckLimit, k.fecGap = 20, 6
	for _, tc := range []struct {
		flight int
		want   uint32
	}{{1, 50}, {19, 54}, {20, 60}, {32, 60}, {128, 77}} {
		if got := k.initialRTO(tc.flight); got != tc.want {
			t.Errorf("flight %d got %d, want %d", tc.flight, got, tc.want)
		}
	}
	k.rx_rto = 90
	if k.initialRTO(32) != 90 {
		t.Fatal("shortened existing RTO")
	}
	k.rx_rto = 50
	s.SetWindowSize(128, 512)
	if k.initialRTO(32) != 50 {
		t.Fatal("manual window kept repair extension")
	}
}

func TestAdaptivePacedDuplexWindow(t *testing.T) {
	for _, tc := range []struct {
		name string
		want uint32
	}{
		{"clean", 382}, {"peer", 300}, {"bounded", 512}, {"partial", 256}, {"not busy", 256},
		{"unpaired", 256}, {"short credit", 128}, {"inflated", 256}, {"retry", 256},
		{"timeout", 128}, {"drop", 128}, {"cooldown", 128}, {"immediate ACK", 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKCP(1, nil)
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			k.snd_una = math.MaxUint32 - 127
			s.EnableAdaptiveSend(128<<10, 1350, true, true)
			a := s.adaptive
			k.snd_wnd, k.rmt_wnd = 256, 1024
			k.minRTT, k.rx_srtt = 40, 41
			k.fecAckLimit, k.fecGap = 20, 6
			k.snd_una += 256
			flight := 128
			switch tc.name {
			case "peer":
				k.rmt_wnd = 300
			case "bounded":
				k.minRTT, k.rx_srtt = 100, 100
			case "partial":
				k.snd_una--
			case "not busy":
				flight--
			case "unpaired":
				k.fecGap = 1
			case "short credit":
				k.rmt_wnd = 128
			case "inflated":
				k.rx_srtt = 51
			case "retry":
				k.retransmits, k.ackRetries = 1, 1
			case "timeout":
				k.retransmits = 1
			case "drop":
				a.queueDrop = true
			case "cooldown":
				a.hadLoss = true
			case "immediate ACK":
				s.SetACKNoDelay(true)
			}
			for range flight {
				k.snd_buf.Push(segment{})
			}
			burst := a.pacer.Burst()
			s.adjustSend(a.next)
			if k.snd_wnd != tc.want || a.pacer.Burst() != burst || a.speed > a.baseRate {
				t.Fatalf("window=%d want=%d, burst=%d rate=%d", k.snd_wnd, tc.want, a.pacer.Burst(), a.speed)
			}
		})
	}
}

type tailRecorder struct {
	net.PacketConn
	packets chan []byte
}

func (r *tailRecorder) WriteTo(b []byte, _ net.Addr) (int, error) {
	r.packets <- bytes.Clone(b)
	return len(b), nil
}

// Stop at data shard 19, where a write boundary used to put the last
// data shard of group A and all three of its repair shards side by side.
func TestInterleavedSplitTail(t *testing.T) {
	for _, mode := range []string{"continue", "timer", "OOB", "close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := &tailRecorder{packets: make(chan []byte, 64)}
				s := &UDPSession{
					conn: out, kcp: NewKCP(1, nil), fecEncoder: newFECEncoder(10, 3, 0),
					chPostProcessing: make(chan sendRequest, 20), postDone: make(chan struct{}),
				}
				push := func(i int) {
					b := defaultBufferPool.Get()[:fecHeaderSizePlus2+IKCP_OVERHEAD+1]
					seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: uint32(i), wnd: 128, data: []byte{byte(i)}}
					copy(seg.encode(b[fecHeaderSizePlus2:]), seg.data)
					s.chPostProcessing <- sendRequest{buffer: b, interleave: true, preferPair: true}
				}
				for i := range 19 {
					push(i)
				}
				go s.postProcess()
				defer func() {
					close(s.chPostProcessing)
					<-s.postDone
					if mode == "close" && len(out.packets) != 22 {
						t.Errorf("close flushed %d packets, want 22", len(out.packets))
					}
				}()
				check := func(n int) {
					t.Helper()
					synctest.Wait()
					if len(out.packets) != n {
						t.Fatalf("got %d packets, want %d", len(out.packets), n)
					}
				}
				check(20)
				time.Sleep(4 * time.Millisecond)
				check(20)
				switch mode {
				case "close":
					return
				case "timer":
					time.Sleep(time.Millisecond)
					check(22)
					push(19)
					check(26)
				case "OOB":
					s.chPostProcessing <- sendRequest{buffer: defaultBufferPool.Get()[:32], oob: true}
					check(23)
					push(19)
					check(27)
				case "continue":
					push(19)
					check(26)
					packets := make([][]byte, 26)
					for i := range packets {
						packets[i] = <-out.packets
					}
					for start := 0; start+5 <= len(packets); start++ {
						k := NewKCP(1, func([]byte, int) {})
						rx := &UDPSession{kcp: k, fecDecoder: newFECDecoder(10, 3)}
						for i, p := range packets {
							if i < start || i >= start+5 {
								rx.kcpInput(p)
							}
						}
						var b [1]byte
						for i := range 20 {
							if k.Recv(b[:]) != 1 || b[0] != byte(i) {
								t.Fatalf("loss at %d corrupted segment %d", start, i)
							}
						}
					}
				}
				n := len(out.packets)
				time.Sleep(6 * time.Millisecond)
				check(n)
			})
		})
	}
}

package kcp

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestFinalWriteProbeBounds(t *testing.T) {
	k := NewKCP(77, nil)
	k.snd_una, k.snd_nxt = 3, 4
	k.snd_buf.Push(segment{sn: 3, xmit: 1})
	k.pendingSince, k.lastInbound = 100, 100
	k.minReplyMs, k.rx_srtt = 11, 14
	const limit = 30 * time.Millisecond
	if k.shortCheckWait(145, limit) != limit || k.shortCheckWait(145, 5*time.Millisecond) != 0 {
		t.Fatal("lost final write or extended busy check")
	}
	k.lastInbound = 144
	if k.shortCheckWait(145, limit) != 0 {
		t.Fatal("recent receive")
	}
	k.lastInbound = 100
	k.rmt_wnd = 0
	if k.shortCheckWait(145, limit) != 0 {
		t.Fatal("zero window")
	}
	k.rmt_wnd = 1
	k.minReplyMs = 40
	if k.shortCheckWait(145, limit) != 0 {
		t.Fatal("long path")
	}
	k.minReplyMs = 2
	k.lastWindowCheck = time.Now()
	if k.shortCheckWait(145, limit) != 0 {
		t.Fatal("probe burst")
	}
}

func TestFinalWriteProbeRetry(t *testing.T) {
	for _, mode := range []string{"reset", "healthy", "progress", "cancel", "close", "silent"} {
		t.Run(mode, func(t *testing.T) {
			sent := make(chan []byte, 4)
			k := NewKCP(12, func(p []byte, n int) { sent <- bytes.Clone(p[:n]) })
			k.snd_una, k.snd_nxt = 3, 4
			k.minReplyMs, k.rx_srtt = 1, 1
			k.snd_buf.Push(segment{sn: 3, xmit: 1})
			k.pendingSince, k.lastInbound = currentMs()-200, currentMs()-200
			s := &UDPSession{kcp: k, die: make(chan struct{})}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result := make(chan bool, 1)
			go func() { result <- s.PeerMissing(ctx, 100*time.Millisecond) }()
			read := func() []byte {
				select {
				case packet := <-sent:
					return packet
				case <-ctx.Done():
					t.Fatal("missing control packet")
					return nil
				}
			}
			first := read()
			if len(first) != IKCP_OVERHEAD || first[4] != IKCP_CMD_WASK {
				t.Fatal("payload replay")
			}
			switch mode {
			case "cancel":
				cancel()
			case "close":
				close(s.die)
			case "progress":
				s.mu.Lock()
				k.rcv_nxt++
				s.mu.Unlock()
			default:
				second := read()
				if !bytes.Equal(first, second) {
					t.Fatal("retry changed the token")
				}
				if mode != "silent" {
					s.mu.Lock()
					if k.reuse == nil {
						s.mu.Unlock()
						t.Fatal("lost waiter")
					}
					if mode == "reset" {
						k.reuse.reply <- 0
					} else {
						k.reuse.reply <- 3
					}
					s.mu.Unlock()
				}
			}
			select {
			case got := <-result:
				if got != (mode == "reset") || len(sent) != 0 || k.reuse != nil || k.snd_nxt != 4 || k.WaitSnd() != 1 {
					t.Fatalf("unexpected state: missing=%v extra=%d", got, len(sent))
				}
			case <-time.After(2 * time.Second):
				t.Fatal("probe timeout")
			}
		})
	}
}

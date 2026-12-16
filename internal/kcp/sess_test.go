package kcp

import (
	"crypto/rand"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/net/ipv4"
)

func TestDropSnmp(t *testing.T) {
	stats := &Snmp{UDPRecvDrops: 17, PostQueueDrops: 29, AcceptQueueDrops: 31, ClientSlotDrops: 34, ClientPendingDrops: 39}
	header, values := stats.Header(), stats.ToSlice()
	if len(header) != len(values) ||
		!slices.Equal(header[len(header)-5:], []string{"UDPRecvDrops", "PostQueueDrops", "AcceptQueueDrops", "ClientSlotDrops", "ClientPendingDrops"}) ||
		!slices.Equal(values[len(values)-5:], []string{"17", "29", "31", "34", "39"}) {
		t.Fatalf("SNMP columns mismatch: %v = %v", header, values)
	}
	stats.Reset()
	if snapshot := stats.Copy(); snapshot.UDPRecvDrops != 0 || snapshot.PostQueueDrops != 0 || snapshot.AcceptQueueDrops != 0 || snapshot.ClientSlotDrops != 0 || snapshot.ClientPendingDrops != 0 {
		t.Fatal("drop counters did not reset")
	}
}

func TestPostQueueDrops(t *testing.T) {
	s := &UDPSession{
		chPostProcessing: make(chan sendRequest, 1),
		die:              make(chan struct{}),
		fecEncoder:       new(fecEncoder),
		kcp:              NewKCP(1, nil),
	}
	before := DefaultSnmp.Copy().PostQueueDrops
	if err := s.SendOOB([]byte("queued")); err != nil {
		t.Fatal(err)
	}
	if err := s.SendOOB([]byte("dropped")); err != nil {
		t.Fatal(err)
	}
	if err := s.enqueuePostProcessing(sendRequest{buffer: defaultBufferPool.Get()}); err != nil {
		t.Fatal(err)
	}
	close(s.die)
	if err := s.SendOOB([]byte("closed")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("closed session returned %v", err)
	}
	defaultBufferPool.Put((<-s.chPostProcessing).buffer)
	if got := DefaultSnmp.Copy().PostQueueDrops - before; got != 2 {
		t.Fatalf("full-queue drops = %d, want 2", got)
	}
}

func TestConversationIDFailure(t *testing.T) {
	original := rand.Reader
	defer func() { rand.Reader = original }()
	rand.Reader = strings.NewReader("x")
	if s, err := DialWithOptions("127.0.0.1:12345", nil, 0, 0); s != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("dial with short randomness returned session=%t, err=%v", s != nil, err)
	}
	if s, err := NewConn2(&net.UDPAddr{}, nil, 0, 0, nil); s != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("NewConn2 with no randomness returned session=%t, err=%v", s != nil, err)
	}
}

func TestAdaptiveSpacedGapEvidence(t *testing.T) {
	for _, tc := range []string{"burst", "expiry", "paced", "outbound"} {
		t.Run(tc, func(t *testing.T) {
			k := NewKCP(1, func([]byte, int) {})
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0), fecDecoder: newFECDecoder(10, 3), chPostProcessing: make(chan sendRequest, 1)}
			s.SetNoDelay(1, 10, 2, 1)
			budget := 4 << 20
			if tc == "paced" {
				budget = 128 << 10
			}
			s.EnableAdaptiveSend(budget, 1350, true, true)
			k.rx_srtt, k.rx_rto = 40, 50
			for range 20 {
				k.Send([]byte{1})
			}
			k.flush(flushEvent)
			check := func(want bool) {
				t.Helper()
				if err := s.enqueuePostProcessing(sendRequest{}); err != nil {
					t.Fatal(err)
				}
				r := <-s.chPostProcessing
				if !r.interleave || r.preferPair != want {
					t.Fatalf("eligible=%v prefer=%v want %v", r.interleave, r.preferPair, want)
				}
			}
			packets := fecPackets(t, 10, 3)
			s.kcpInput(packets[1])
			s.kcpInput(packets[2]) // same leading hole
			check(true)
			s.kcpInput(packets[0])
			s.kcpInput(packets[4]) // a second distinct single gap
			check(tc == "paced")
			switch tc {
			case "burst":
				s.kcpInput(packets[3])
				s.kcpInput(packets[9])
				check(true)
			case "expiry":
				for range 8 {
					s.adjustSend(s.adaptive.next)
				}
				check(true)
			case "outbound":
				s.adaptive.noteRetry(10)
				s.adaptive.noteRetry(11)
				check(true)
			}
		})
	}
}

func TestAdaptivePacedPacketCharge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			kb     int
			manual string
			want   int
		}{
			{64, "", 2 * mtuLimit}, {128, "", 675 + 1000}, {256, "", 1064},
			{64, "window", 1064}, {64, "rate", 1064},
		} {
			out := &tailRecorder{packets: make(chan []byte, 2)}
			k := NewKCP(1, nil)
			s := &UDPSession{conn: out, kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.EnableAdaptiveSend(tc.kb<<10, 1350, true, true)
			s.SharePacing(new(PacingGroup))
			switch tc.manual {
			case "window":
				s.SetWindowSize(128, 512)
			case "rate":
				s.SetRateLimit(1 << 20)
			}
			p := s.rateLimiter.Load()
			now := time.Now()
			before := p.TokensAt(now)
			s.transmitQueue([]ipv4.Message{
				{Buffers: [][]byte{make([]byte, 64)}},
				{Buffers: [][]byte{make([]byte, 1000)}},
			})
			if got := int(before - p.TokensAt(now)); got != tc.want || len(out.packets) != 2 {
				t.Fatalf("budget %d override %q charge %d want %d sent %d", tc.kb, tc.manual, got, tc.want, len(out.packets))
			}
			if p.shared != nil && int(before-p.shared.TokensAt(now)) != tc.want {
				t.Fatal("shared and local charges differ")
			}
			if len(<-out.packets) != 64 || len(<-out.packets) != 1000 {
				t.Fatal("pacing changed packet length or order")
			}
		}
	})
}

func TestAdaptiveDuplexACKBatch(t *testing.T) {
	for _, mode := range []string{"fourth", "tick", "repair", "immediate"} {
		t.Run(mode, func(t *testing.T) {
			sent := 0
			k := NewKCP(1, func([]byte, int) { sent++ })
			s := &UDPSession{kcp: k, fecEncoder: newFECEncoder(10, 3, 0)}
			s.SetWindowSize(128, 512)
			s.SetNoDelay(1, 10, 2, 1)
			s.EnableAdaptiveSend(128<<10, 1350, true, true)
			k.rx_srtt, k.rx_rto = 40, 50
			k.fecAckLimit, k.fecGap = 20, 6
			for range 24 {
				k.Send([]byte{1})
			}
			k.flush(flushEvent)
			sent = 0
			input := func(i uint32, kind PacketType) {
				t.Helper()
				b := make([]byte, IKCP_OVERHEAD+1)
				seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, sn: i, una: i + 1, wnd: 128, data: []byte{1}}
				copy(seg.encode(b), seg.data)
				if ret := k.Input(b, kind, s.ackNoDelay); ret != 0 {
					t.Fatalf("Input: %d", ret)
				}
			}
			if mode == "immediate" {
				s.SetACKNoDelay(true)
				input(0, IKCP_PACKET_REGULAR)
			} else {
				for i := range uint32(2) {
					input(i, IKCP_PACKET_REGULAR)
				}
				if sent != 0 || len(k.acklist) != 2 {
					t.Fatal("flushed an ACK for each incoming UNA")
				}
				switch mode {
				case "fourth":
					input(2, IKCP_PACKET_REGULAR)
					if sent != 0 {
						t.Fatal("flushed on the third ACK")
					}
					input(3, IKCP_PACKET_REGULAR)
				case "tick":
					k.flush(IKCP_FLUSH_FULL)
				case "repair":
					input(2, IKCP_PACKET_FEC)
				}
			}
			if sent != 1 || len(k.acklist) != 0 {
				t.Fatalf("sent %d pending %d", sent, len(k.acklist))
			}
		})
	}
}

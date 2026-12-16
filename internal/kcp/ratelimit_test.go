package kcp

import (
	"bytes"
	"net"
	"testing"

	"golang.org/x/net/ipv4"
	"golang.org/x/time/rate"
)

type packetRecorder struct {
	net.PacketConn
	packets  [][]byte
	writeErr error
}

func (r *packetRecorder) WriteTo(b []byte, _ net.Addr) (int, error) {
	r.packets = append(r.packets, bytes.Clone(b))
	if r.writeErr != nil {
		return 0, r.writeErr
	}
	return len(b), nil
}

func TestWriteFailureStopsLaterBatches(t *testing.T) {
	out := &packetRecorder{writeErr: net.ErrClosed}
	s := &UDPSession{conn: out, kcp: NewKCP(1, nil), chSocketWriteError: make(chan struct{})}
	queue := make([]ipv4.Message, maxBatchSize+1)
	for i := range queue {
		queue[i].Buffers = [][]byte{{byte(i)}}
	}
	s.transmitQueue(queue)
	if len(out.packets) != 1 || s.socketWriteError.Load() == nil {
		t.Fatalf("expected one failed write, got %d attempts", len(out.packets))
	}
}

func TestRateLimitRefusalStopsQueue(t *testing.T) {
	out := new(packetRecorder)
	s := &UDPSession{conn: out, kcp: NewKCP(1, nil), chSocketWriteError: make(chan struct{})}
	// The first batch exceeds this artificial burst by one byte. The last
	// packet would fit on its own, but must not bypass the refused batch.
	s.rateLimiter.Store(&sendPacer{Limiter: rate.NewLimiter(1<<20, maxBatchSize-1)})
	queue := make([]ipv4.Message, maxBatchSize+1)
	for i := range queue {
		queue[i].Buffers = [][]byte{{byte(i)}}
	}
	s.transmitQueue(queue)
	select {
	case <-s.chSocketWriteError:
		if _, ok := s.socketWriteError.Load().(error); !ok {
			t.Fatal("missing socket write error")
		}
	default:
		t.Fatal("rate limiter refusal did not notify the writer")
	}
	if len(out.packets) != 0 {
		t.Fatalf("sent %d packets after rate limiter refusal", len(out.packets))
	}
}

func TestRateLimitedFECBatch(t *testing.T) {
	t.Run("FEC", func(t *testing.T) {
		// Two groups of 30 data and 3 parity packets fill one 66-packet batch.
		checkFECBatch(t, 30, 2, 0, false)
	})
	t.Run("FECWithDuplicates", func(t *testing.T) {
		// The last duplicate brings the queue to 64 just before parity.
		checkFECBatch(t, maxBatchSize/2, 1, 1, false)
	})
}

func TestAdaptiveFECBatch(t *testing.T) {
	checkFECBatch(t, maxBatchSize/2, 1, 1, true)
}

func checkFECBatch(t *testing.T, data, groups, dup int, adaptive bool) {
	const parity = 3
	out := new(packetRecorder)
	s := &UDPSession{
		conn:               out,
		kcp:                NewKCP(1, nil),
		die:                make(chan struct{}),
		postDone:           make(chan struct{}),
		chPostProcessing:   make(chan sendRequest, groups*data),
		chSocketWriteError: make(chan struct{}),
		fecEncoder:         newFECEncoder(data, parity, 0),
		dup:                dup,
	}
	if adaptive {
		s.EnableAdaptiveSend(64<<10, mtuLimit, true, true)
	} else {
		s.SetRateLimit(1 << 30)
	}

	// Compute the expected wire bytes independently of the send queue.
	ref := newFECEncoder(data, parity, 0)
	var want [][]byte
	for i := range groups * data {
		buf := bytes.Repeat([]byte{byte(i)}, mtuLimit)
		s.chPostProcessing <- sendRequest{buffer: buf}
		packet := bytes.Clone(buf)
		ecc := ref.encode(packet, maxFECEncodeLatency)
		for j := 0; j <= dup; j++ {
			want = append(want, packet)
		}
		for _, shard := range ecc {
			want = append(want, bytes.Clone(shard)) // encoder reuses parity buffers
		}
	}
	// End the input without canceling the pacing wait for the last batch.
	close(s.chPostProcessing)
	s.postProcess()
	if count := groups * (data*(1+dup) + parity); len(want) != count || len(out.packets) != count {
		t.Fatalf("sent %d packets, reference %d, want %d", len(out.packets), len(want), count)
	}
	for i, packet := range out.packets {
		if !bytes.Equal(packet, want[i]) {
			t.Fatalf("packet %d reordered or corrupted", i)
		}
	}
}

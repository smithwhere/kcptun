//go:build linux

package kcp

import (
	"errors"
	"io"
	"net"
	"testing"

	"golang.org/x/net/ipv4"
)

type partialBatchWriter struct {
	batchConn
	sizes []int
	stall bool
}

func (c *partialBatchWriter) WriteBatch(queue []ipv4.Message, flags int) (int, error) {
	c.sizes = append(c.sizes, len(queue))
	if c.stall {
		// Bound the test even if the sender spins on zero progress.
		if len(c.sizes) > 1 {
			return 0, net.ErrClosed
		}
		return 0, nil
	}
	return 1, nil
}

func TestBatchWriteProgress(t *testing.T) {
	for _, stall := range []bool{false, true} {
		writer := &partialBatchWriter{stall: stall}
		s := &UDPSession{kcp: NewKCP(1, nil), chSocketWriteError: make(chan struct{})}
		s.platform.batchConn = writer
		msg := ipv4.Message{Buffers: [][]byte{{1, 2, 3}}}
		s.transmitQueue([]ipv4.Message{msg, msg})
		err, _ := s.socketWriteError.Load().(error)
		if stall {
			if len(writer.sizes) != 1 || !errors.Is(err, io.ErrNoProgress) {
				t.Fatalf("zero progress: batches %v, error %v", writer.sizes, err)
			}
		} else if len(writer.sizes) != 2 || writer.sizes[0] != 2 || writer.sizes[1] != 1 || err != nil {
			t.Fatalf("partial write: batches %v, error %v", writer.sizes, err)
		}
	}
}

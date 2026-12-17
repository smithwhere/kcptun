package kcp

import (
	"errors"
	"net"
	"testing"

	"golang.org/x/net/ipv4"
)

type pendingFlow struct{}

func (pendingFlow) Error() string      { return "pending flow" }
func (pendingFlow) RawTCPFlowPending() {}

type firstWriteFailure struct {
	net.PacketConn
	err   error
	calls int
}

func (c *firstWriteFailure) WriteTo(b []byte, _ net.Addr) (int, error) {
	c.calls++
	if c.calls == 1 {
		return 0, c.err
	}
	return len(b), nil
}

func TestDefaultTxPendingFlowIsOneDrop(t *testing.T) {
	conn := &firstWriteFailure{err: pendingFlow{}}
	s := &UDPSession{conn: conn, chSocketWriteError: make(chan struct{})}
	queue := []ipv4.Message{
		{Buffers: [][]byte{[]byte("dropped")}},
		{Buffers: [][]byte{[]byte("sent")}},
	}
	before := DefaultSnmp.Copy()
	s.defaultTx(queue)
	after := DefaultSnmp.Copy()
	if s.socketWriteError.Load() != nil || conn.calls != 2 {
		t.Fatal("a pending flow must leave later sends enabled")
	}
	if after.OutPkts-before.OutPkts != 1 || after.OutBytes-before.OutBytes != 4 {
		t.Fatal("pending write counted as a transmission")
	}

	// An ordinary write error still terminates the batch and the session.
	conn.calls = 0
	conn.err = net.ErrClosed
	s.defaultTx(queue)
	err, _ := s.socketWriteError.Load().(error)
	if conn.calls != 1 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("calls=%d, err=%v", conn.calls, err)
	}
}

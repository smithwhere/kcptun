package kcp

import (
	"crypto/rand"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"testing"
)

func TestDropSnmp(t *testing.T) {
	stats := &Snmp{UDPRecvDrops: 17, PostQueueDrops: 29}
	header, values := stats.Header(), stats.ToSlice()
	if len(header) != len(values) ||
		!slices.Equal(header[len(header)-2:], []string{"UDPRecvDrops", "PostQueueDrops"}) ||
		!slices.Equal(values[len(values)-2:], []string{"17", "29"}) {
		t.Fatalf("SNMP columns mismatch: %v = %v", header, values)
	}
	stats.Reset()
	if snapshot := stats.Copy(); snapshot.UDPRecvDrops != 0 || snapshot.PostQueueDrops != 0 {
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

func TestAggregateQueueGauges(t *testing.T) {
	var a, b queueGauges
	var stats Snmp
	a.update(&stats, 2, 3, 4)
	b.update(&stats, 1, 1, 1)
	stats.Reset()
	b.update(&stats, 0, 0, 0)
	if stats.RingBufferSndQueue != 2 || stats.RingBufferRcvQueue != 3 || stats.RingBufferSndBuffer != 4 {
		t.Fatal("idle peer changed another session's queue depths")
	}
	a.update(&stats, 0, 0, 0)
	if stats.RingBufferSndQueue|stats.RingBufferRcvQueue|stats.RingBufferSndBuffer != 0 {
		t.Fatal("closed connection contributed queue depth")
	}
}

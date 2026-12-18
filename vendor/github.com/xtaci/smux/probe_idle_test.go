package smux

import "testing"

func TestIdleForProbeKeepsHalfClosedStream(t *testing.T) {
	s := &Session{streams: make(map[uint32]*stream)}
	if !s.IdleForProbe() {
		t.Fatal("empty session")
	}
	st := &stream{chWriteClosed: make(chan struct{})}
	s.streams[1] = st
	if s.IdleForProbe() {
		t.Fatal("active writer")
	}
	close(st.chWriteClosed)
	if !s.IdleForProbe() || s.NumStreams() != 1 {
		t.Fatal("must retain the read half")
	}
	s.streams[2] = &stream{chWriteClosed: make(chan struct{})}
	if s.IdleForProbe() {
		t.Fatal("second stream")
	}
}

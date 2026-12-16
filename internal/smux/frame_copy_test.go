package smux

import (
	"bytes"
	"testing"
)

// Exercise the owned copy and result round trip independently of transport I/O.
func BenchmarkWriteFrameCopy(b *testing.B) {
	s := &Session{shaper: make(chan writeRequest)}
	f := newFrame(1, cmdPSH, 1)
	f.data = bytes.Repeat([]byte{1}, 8192)
	go func() {
		for req := range s.shaper {
			req.result <- writeResult{n: len(req.frame.data)}
		}
	}()
	defer close(s.shaper)
	b.ReportAllocs()
	b.SetBytes(int64(len(f.data)))
	for b.Loop() {
		if n, err := s.writeFrameInternal(f, nil, CLSDATA); err != nil || n != len(f.data) {
			b.Fatalf("write = %d, %v", n, err)
		}
	}
}

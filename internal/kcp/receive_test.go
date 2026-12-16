package kcp

import (
	"bytes"
	"testing"
)

func TestReceiveGapAndFullWindow(t *testing.T) {
	k := NewKCP(1, nil)
	k.rcv_wnd = 3
	start := ^uint32(0) - 1 // the buffered third packet wraps to zero
	k.rcv_nxt = start
	push := func(offset uint32, value byte, repeat bool) {
		t.Helper()
		data := []byte{value}
		if got := k.parse_data(segment{sn: start + offset, data: data}); got != repeat {
			t.Fatalf("packet %d repeat = %v, want %v", offset, got, repeat)
		}
		data[0] = 'x' // the input belongs to the socket read loop
	}
	push(2, 'c', false)
	push(2, 'X', true)
	push(3, 'X', true) // outside the current window
	push(0, 'a', false)
	if k.rcv_queue.Len() != 1 || k.rcv_buf.Len() != 1 {
		t.Fatal("advanced past a gap")
	}
	push(1, 'b', false)
	push(0, 'X', true)
	push(4, 'e', false)
	push(3, 'd', false)
	push(3, 'X', true)
	if k.rcv_queue.Len() != 3 || k.rcv_buf.Len() != 2 || k.rcv_nxt != start+3 {
		t.Fatal("did not respect the full receive window")
	}

	var buf [1]byte
	for i, want := range []byte("abcde") {
		if n := k.Recv(buf[:]); n != 1 || buf[0] != want {
			t.Fatalf("read %d = %d bytes %q, want %q", i, n, buf, want)
		}
		if open := k.probe&IKCP_ASK_TELL != 0; open != (i >= 2) {
			t.Fatalf("wrong window update after read %d", i)
		}
	}
	if k.rcv_nxt != start+5 || k.rcv_buf.Len() != 0 || k.PeekSize() != -1 {
		t.Fatal("receive state not drained")
	}
}

func TestReceiveFragmentOrder(t *testing.T) {
	k := NewKCP(1, nil)
	k.parse_data(segment{sn: 1, data: []byte("end")})
	k.parse_data(segment{sn: 0, frg: 1, data: []byte("start")})
	var dst [8]byte
	if k.Recv(dst[:7]) != -2 || k.PeekSize() != len(dst) {
		t.Fatal("short read consumed part of a message")
	}
	if n := k.Recv(dst[:]); n != len(dst) || string(dst[:]) != "startend" {
		t.Fatalf("reassembled %d bytes %q", n, dst)
	}
}

func TestPacketPoolSize(t *testing.T) {
	if err := defaultBufferPool.Put(make([]byte, mtuLimit-1)); err != errBufferSizeMismatch {
		t.Fatalf("undersized buffer returned %v", err)
	}
	if err := defaultBufferPool.Put(defaultBufferPool.Get()[:0]); err != nil {
		t.Fatal(err)
	}
	b := defaultBufferPool.Get()
	if len(b) != mtuLimit || cap(b) != mtuLimit {
		t.Fatalf("got len=%d cap=%d", len(b), cap(b))
	}
	defaultBufferPool.Put(b)
}

func BenchmarkInOrderReceive(b *testing.B) {
	k := NewKCP(1, nil)
	src := bytes.Repeat([]byte{1}, 1300)
	dst := make([]byte, len(src))
	b.ReportAllocs()
	b.SetBytes(int64(len(src)))
	for b.Loop() {
		if k.parse_data(segment{sn: k.rcv_nxt, data: src}) || k.Recv(dst) != len(src) {
			b.Fatal("receive failed")
		}
	}
}

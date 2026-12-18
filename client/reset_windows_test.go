package main

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

// Repeated slow-open checks must preserve a half-closed caller's entire
// request and leave the reverse direction open for the response.
func TestCallerResetWindowsHalfClose(t *testing.T) {
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	out, err := net.DialTCP("tcp4", nil, l.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	in, err := l.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	for _, c := range []*net.TCPConn{out, in} {
		if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	payload := bytes.Repeat([]byte("request\x00"), 512)
	if _, err := out.Write(payload); err != nil {
		t.Fatal(err)
	}
	if callerReset(in) {
		t.Fatal("unread request treated as a reset")
	}
	if err := out.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		time.Sleep(time.Millisecond)
		if callerReset(in) {
			t.Fatal("abandoned a half-closed request")
		}
	}
	got, err := io.ReadAll(in)
	if err != nil || !bytes.Equal(got, payload) || callerReset(in) {
		t.Fatalf("request after FIN: got %d bytes, err %v", len(got), err)
	}
	if _, err := in.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	var reply [2]byte
	if _, err := io.ReadFull(out, reply[:]); err != nil || string(reply[:]) != "ok" {
		t.Fatalf("response after FIN: %q, err %v", reply, err)
	}
}

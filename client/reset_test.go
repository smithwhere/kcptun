//go:build linux || darwin || freebsd || windows

package main

import (
	"net"
	"testing"
	"time"
)

func TestCallerResetBehindUnreadBytes(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for _, reset := range []bool{false, true} {
		c, err := net.Dial("tcp4", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		in, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		if _, err := c.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		tcp := c.(*net.TCPConn)
		if reset {
			if err := tcp.SetLinger(0); err != nil {
				t.Fatal(err)
			}
			tcp.Close()
			end := time.Now().Add(time.Second)
			for !callerReset(in) {
				if time.Now().After(end) {
					t.Fatal("reset not detected")
				}
				time.Sleep(time.Millisecond)
			}
		} else {
			if err := tcp.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if callerReset(in) {
				t.Fatal("half close treated as a reset")
			}
			var b [1]byte
			if _, err := in.Read(b[:]); err != nil || b[0] != 'x' {
				t.Fatalf("lost request: %v", err)
			}
			if callerReset(in) {
				t.Fatal("clean EOF treated as reset")
			}
		}
	}
}

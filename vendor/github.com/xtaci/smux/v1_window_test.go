package smux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestV1WindowCompatibility(t *testing.T) {
	for _, pair := range [][2]bool{{true, true}, {false, true}, {true, false}} {
		c, s := DefaultConfig(), DefaultConfig()
		c.OfferV1Window, s.OfferV1Window = pair[0], pair[1]
		c.KeepAliveDisabled, s.KeepAliveDisabled = true, true
		a, b := net.Pipe()
		deadline := time.Now().Add(5 * time.Second)
		a.SetDeadline(deadline)
		b.SetDeadline(deadline)
		client, err := Client(a, c)
		if err != nil {
			t.Fatal(err)
		}
		server, err := Server(b, s)
		if err != nil {
			t.Fatal(err)
		}
		sender, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		receiver, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		payload := bytes.Repeat([]byte("stream"), 100000)
		written := make(chan error, 1)
		go func() {
			_, err := sender.Write(payload)
			written <- err
		}()
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(receiver, got); err != nil || !bytes.Equal(payload, got) {
			t.Fatalf("offer %v: bad transfer: %v", pair, err)
		}
		if err := <-written; err != nil {
			t.Fatal(err)
		}
		if server.windowUpdates() != (pair[0] && pair[1]) {
			t.Fatalf("flow control incorrectly negotiated: %v", pair)
		}
		client.Close()
		server.Close()
	}
}

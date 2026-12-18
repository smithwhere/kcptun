package smux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestV1OfferAndFallback(t *testing.T) {
	for _, offer := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
		a, b := net.Pipe()
		clientCfg, serverCfg := DefaultConfig(), DefaultConfig()
		clientCfg.OfferV1Window, serverCfg.OfferV1Window = offer[0], offer[1]
		clientCfg.KeepAliveDisabled, serverCfg.KeepAliveDisabled = true, true
		client, err := Client(a, clientCfg)
		if err != nil {
			t.Fatal(err)
		}
		server, err := Server(b, serverCfg)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		a.SetDeadline(deadline)
		b.SetDeadline(deadline)
		server.SetDeadline(deadline)
		c, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		s, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(deadline)
		s.SetDeadline(deadline)
		want := bytes.Repeat([]byte("chunks"), 128*1024)
		for _, pair := range [][2]*Stream{{c, s}, {s, c}} {
			done := make(chan error, 1)
			go func(from *Stream) { _, err := from.Write(want); done <- err }(pair[0])
			buf := make([]byte, len(want))
			if _, err := io.ReadFull(pair[1], buf); err != nil || !bytes.Equal(buf, want) {
				t.Fatalf("offers %v: transfer failure %v", offer, err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		enabled := offer[0] && offer[1]
		if client.windowUpdates() != enabled || server.windowUpdates() != enabled {
			t.Fatalf("offers %v not negotiated", offer)
		}
		client.Close()
		server.Close()
	}
}

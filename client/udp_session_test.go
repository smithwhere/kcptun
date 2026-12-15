package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
	"github.com/smithwhere/kcptun/internal/smux"
	"github.com/smithwhere/kcptun/std"
)

func loopbackConfig(remote string, noComp bool) *Config {
	cfg := &Config{
		RemoteAddr: remote,
		BaseConfig: std.BaseConfig{
			MTU: 1350, SndWnd: 128, RcvWnd: 512, Mode: "fast3",
			SockBuf: std.DefaultClientSockBuf, NoComp: noComp,
			SmuxVer: 1, SmuxBuf: 4 << 20, StreamBuf: 2 << 20, FrameSize: 8192, KeepAlive: 10,
		},
	}
	cfg.ApplyMode()
	return cfg
}

func loopbackClient(t *testing.T, remote string, noComp bool) *smux.Session {
	t.Helper()
	session, err := createConn(loopbackConfig(remote, noComp), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func TestClientUDPBufferFailureClosesSession(t *testing.T) {
	// Bypass startup validation to exercise cleanup after the UDP dial.
	cfg := loopbackConfig("127.0.0.1:29901", true)
	cfg.SockBuf = -1
	before := kcp.DefaultSnmp.Copy().CurrEstab
	session, err := createConn(cfg, nil)
	if session != nil {
		session.Close()
		t.Fatal("created a session after UDP buffer setup failed")
	}
	if err == nil || !strings.Contains(err.Error(), "sockbuf") {
		t.Fatalf("expected a sockbuf error, got %v", err)
	}
	if after := kcp.DefaultSnmp.Copy().CurrEstab; after != before {
		t.Fatalf("buffer failure leaked a KCP session: before=%d after=%d", before, after)
	}
}

// Rebinding verifies that Close released the underlying UDP socket.
func checkUDPReleased(t *testing.T, addr net.Addr) {
	t.Helper()
	local, ok := addr.(*net.UDPAddr)
	if !ok || local.Port == 0 {
		t.Fatalf("expected a bound UDP address, got %v", addr)
	}
	probe, err := net.ListenUDP("udp4", local)
	if err != nil {
		t.Fatalf("rebind after session close: %v", err)
	}
	probe.Close()
}

func TestClientUDPBurstAndClose(t *testing.T) {
	listener, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline := time.Now().Add(10 * time.Second)
	listener.SetReadDeadline(deadline)
	client := loopbackClient(t, listener.Addr().String(), true)
	local := client.LocalAddr()
	out, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	out.SetDeadline(deadline)

	conn, err := listener.AcceptKCP()
	if err != nil {
		t.Fatal(err)
	}
	conn.SetStreamMode(true)
	conn.SetNoDelay(1, 10, 2, 1)
	conn.SetWindowSize(128, 512)
	server, err := smux.Server(conn, nil)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	defer server.Close()
	server.SetDeadline(deadline)
	in, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	in.SetDeadline(deadline)

	// One write spans many datagrams. Number every word to catch reordering,
	// duplication and corruption across frame and datagram boundaries.
	payload := make([]byte, 128<<10)
	for i := 0; i < len(payload); i += 4 {
		binary.LittleEndian.PutUint32(payload[i:], uint32(i))
	}
	checkBurst := func(src, dst *smux.Stream) {
		t.Helper()
		if n, err := src.Write(payload); err != nil || n != len(payload) {
			t.Fatalf("burst write: %d bytes, %v", n, err)
		}
		got := make([]byte, len(payload))
		if n, err := io.ReadFull(dst, got); err != nil {
			t.Fatalf("burst read: %d bytes, %v", n, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("burst payload corrupted")
		}
	}
	checkBurst(in, out)
	checkBurst(out, in)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	checkUDPReleased(t, local)
}

func TestCanceledPrewarmReleasesUDPSocket(t *testing.T) {
	peer, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	session := loopbackClient(t, peer.LocalAddr().String(), false)
	local := session.LocalAddr()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var slot timedSession
	prewarmSlotContext(ctx, new(sync.Mutex), &slot, 0, nil, func() (*smux.Session, error) {
		cancel() // Dial completed, but the slot no longer needs the compressed session.
		return session, nil
	})
	if slot.session != nil || !session.IsClosed() {
		t.Fatal("cancelled prewarm retained a session")
	}
	checkUDPReleased(t, local)
}

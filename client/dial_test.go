package main

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

func TestParseRemoteAddressBeforeDNS(t *testing.T) {
	for _, tt := range []struct {
		addr, host string
		min, max   uint64
	}{
		{"not-yet-available.invalid:29900", "not-yet-available.invalid", 29900, 29900},
		{"127.0.0.1:1-65535", "127.0.0.1", 1, 65535},
		{"[::1]:29900-29905", "::1", 29900, 29905},
		{"[fe80::1%eth0]:29900", "fe80::1%eth0", 29900, 29900},
	} {
		got, err := parseRemoteAddress(tt.addr)
		if err != nil || got.Host != tt.host || got.MinPort != tt.min || got.MaxPort != tt.max {
			t.Errorf("parseRemoteAddress(%q) = %+v, %v", tt.addr, got, err)
		}
	}
}

func TestParseRemoteAddressRejectsInvalidSettings(t *testing.T) {
	for _, addr := range []string{
		"", ":29900", "[]:29900", " :29900", "localhost", "127.0.0.1:0",
		"127.0.0.1:70000", "[::1]:3000-2000", "::1:29900",
	} {
		if _, err := parseRemoteAddress(addr); err == nil || !strings.Contains(err.Error(), "remoteaddr") {
			t.Errorf("parseRemoteAddress(%q) returned %v, want remoteaddr error", addr, err)
		}
	}
}

func TestDialUsesEachConfiguredRemoteAddress(t *testing.T) {
	for _, address := range []string{"127.0.0.1:29901", "127.0.0.1:29902"} {
		conn, err := dial(&Config{RemoteAddr: address}, nil)
		if err != nil {
			t.Fatalf("dial(%q): %v", address, err)
		}
		want, err := net.ResolveUDPAddr("udp", address)
		if err != nil {
			conn.Close()
			t.Fatal(err)
		}
		got := conn.RemoteAddr().(*net.UDPAddr)
		if !got.IP.Equal(want.IP) || got.Port != want.Port {
			conn.Close()
			t.Fatalf("dial(%q) connected to %s instead of %s", address, got, want)
		}
		conn.Close()
	}
}

func TestDialRejectsNewInvalidRemoteAfterValidRemote(t *testing.T) {
	conn, err := dial(&Config{RemoteAddr: "127.0.0.1:29901"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()

	if conn, err := dial(&Config{RemoteAddr: "127.0.0.1:70000"}, nil); err == nil {
		conn.Close()
		t.Fatal("invalid remote must not reuse a prior address")
	}
}

func TestResolveRemoteCancelsBlockedDNS(t *testing.T) {
	started := make(chan struct{}, 1)
	resolver := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err := resolveRemote(ctx, resolver, "blocked.example", 29900)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DNS timeout, got %v", err)
	}
	select {
	case <-started:
	default:
		t.Fatal("resolver dial not called")
	}
}

func TestPreferIPv4Address(t *testing.T) {
	v6 := net.IPAddr{IP: net.ParseIP("2001:db8::1")}
	v4 := net.IPAddr{IP: net.ParseIP("192.0.2.1")}
	if got := preferredIP([]net.IPAddr{v6, v4}); !got.IP.Equal(v4.IP) {
		t.Fatalf("got %v, want IPv4", got)
	}
	if got := preferredIP([]net.IPAddr{v6}); !got.IP.Equal(v6.IP) {
		t.Fatalf("lost IPv6 fallback: %v", got)
	}
}

// tcpReplyConn mirrors tcpraw.ReadFrom's address type on ordinary loopback.
// Embed PacketConn so KCP exercises its non-UDP receive path, even on Linux.
type tcpReplyConn struct{ net.PacketConn }

func (c tcpReplyConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, a, err := c.PacketConn.ReadFrom(b)
	if err != nil {
		return n, a, err
	}
	addr := a.(*net.UDPAddr)
	return n, &net.TCPAddr{IP: addr.IP, Port: addr.Port, Zone: addr.Zone}, nil
}

func (c tcpReplyConn) WriteTo(b []byte, a net.Addr) (int, error) {
	addr, err := net.ResolveUDPAddr("udp", a.String())
	if err != nil {
		return 0, err
	}
	return c.PacketConn.WriteTo(b, addr)
}

func TestTCPReplyAddress(t *testing.T) {
	listener, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	raw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	session, err := newTCPSession(tcpReplyConn{raw}, listener.Addr().String(), &Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	deadline := time.Now().Add(3 * time.Second)
	listener.SetReadDeadline(deadline)
	session.SetDeadline(deadline)
	if _, err = session.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	peer, err := listener.AcceptKCP()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peer.SetDeadline(deadline)
	buf := make([]byte, 4)
	if _, err = io.ReadFull(peer, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("request %q: %v", buf, err)
	}
	if _, err = peer.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(session, buf); err != nil || string(buf) != "pong" {
		t.Fatalf("reply %q: %v (peer type %T)", buf, err, session.RemoteAddr())
	}
}

func TestTCPRemoteKeepsIPv6Zone(t *testing.T) {
	raw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	session, err := newTCPSession(tcpReplyConn{raw}, "[fe80::1%eth0]:29900", &Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	addr, ok := session.RemoteAddr().(*net.TCPAddr)
	if !ok || addr.Zone != "eth0" || addr.Port != 29900 {
		t.Fatalf("incorrect peer: %#v", session.RemoteAddr())
	}
}

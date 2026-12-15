package std

import (
	"errors"
	"net"
	"syscall"
	"testing"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

func TestIPv6DSCPTrafficClass(t *testing.T) {
	lis, err := kcp.ListenWithOptions("[::1]:0", nil, 0, 0)
	if errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EPROTONOSUPPORT) || errors.Is(err, syscall.EADDRNOTAVAIL) {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	// Bind explicitly to IPv6 even on hosts without IPv4-mapped IPv6 sockets.
	conn, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Fatal(err)
	}
	session, err := kcp.NewConn4(1, lis.Addr(), nil, 0, 0, true, conn)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	defer session.Close()

	type dscpSocket interface {
		SetDSCP(int) error
		Control(func(net.PacketConn) error) error
	}
	for _, socket := range []dscpSocket{lis, session} {
		if err := socket.SetDSCP(46); err != nil {
			t.Errorf("%T SetDSCP: %v", socket, err)
			continue
		}
		var got int
		err := socket.Control(func(pc net.PacketConn) error {
			raw, err := pc.(*net.UDPConn).SyscallConn()
			if err != nil {
				return err
			}
			var sockErr error
			if err := raw.Control(func(fd uintptr) {
				got, sockErr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_TCLASS)
			}); err != nil {
				return err
			}
			return sockErr
		})
		if err != nil {
			t.Errorf("%T IPV6_TCLASS readback: %v", socket, err)
		} else if got != 184 { // DSCP occupies the upper six bits, ECN the lower two.
			t.Errorf("%T IPV6_TCLASS = %d, want 184 for DSCP 46", socket, got)
		}
	}
}

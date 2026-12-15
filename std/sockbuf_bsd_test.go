//go:build darwin || freebsd

package std

import (
	"math"
	"net"
	"strings"
	"testing"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
	"golang.org/x/sys/unix"
)

func TestNativeBSDSocketBuffers(t *testing.T) {
	// Verify the native kernel ceiling separately from the socket readback.
	raw, err := unix.SysctlRaw("kern.ipc.maxsockbuf")
	if err != nil {
		t.Fatal(err)
	}
	var ceiling uint64
	switch len(raw) {
	case 4:
		n, e := unix.SysctlUint32("kern.ipc.maxsockbuf")
		if e != nil {
			t.Fatal(e)
		}
		ceiling = uint64(n)
	case 8:
		ceiling, err = unix.SysctlUint64("kern.ipc.maxsockbuf")
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unexpected sysctl length %d", len(raw))
	}
	if ceiling == 0 {
		t.Fatal("invalid socket ceiling")
	}
	if r, w := udpBufferSizes(math.MaxInt32); uint64(r) != min(ceiling, math.MaxInt32) || r != w {
		t.Fatalf("ceiling=%d, got %d/%d", ceiling, r, w)
	}
	l, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s, err := kcp.DialWithOptions(l.Addr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	buf := captureSocketBufferLog(t)
	for _, target := range []socketBufferTarget{l, s} {
		for _, requested := range []int{DefaultClientSockBuf, 128 << 10} {
			buf.Reset()
			budget, err := ConfigureSocketBuffersWithBudget(target, requested)
			if err != nil {
				t.Fatal(err)
			}
			if budget <= 0 || !strings.Contains(buf.String(), "effective_rcv=") || strings.Contains(buf.String(), "warning:") {
				t.Fatalf("budget=%d: %s", budget, buf)
			}
			if err := target.Control(func(conn net.PacketConn) error {
				udp := conn.(*net.UDPConn)
				raw, err := udp.SyscallConn()
				if err != nil {
					return err
				}
				return raw.Control(func(fd uintptr) {
					r, er := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
					w, ew := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
					if er != nil || ew != nil || min(r, w) != budget {
						t.Errorf("native %d/%d budget=%d errors=%v/%v", r, w, budget, er, ew)
					}
				})
			}); err != nil {
				t.Fatal(err)
			}
			t.Logf("%T kern.ipc.maxsockbuf=%d %s", target, ceiling, strings.TrimSpace(buf.String()))
		}
	}
}

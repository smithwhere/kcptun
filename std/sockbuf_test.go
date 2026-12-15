package std

import (
	"bytes"
	"errors"
	"log"
	"math"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// Tests capturing the process-wide logger must not run in parallel.
func captureSocketBufferLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	writer, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() {
		log.SetFlags(flags)
		log.SetOutput(writer)
	})
	return &buf
}

func TestValidateSockBuf(t *testing.T) {
	for _, n := range []int{1, 4 << 20, DefaultClientSockBuf, math.MaxInt32} {
		if err := ValidateSockBuf(n); err != nil {
			t.Errorf("ValidateSockBuf(%d): %v", n, err)
		}
	}
	invalid := []int{-1, 0}
	if strconv.IntSize == 64 {
		tooLarge := int64(math.MaxInt32) + 1
		invalid = append(invalid, int(tooLarge))
	}
	for _, n := range invalid {
		var target testBufferTarget
		if err := ConfigureSocketBuffers(&target, n); err == nil {
			t.Errorf("accepted invalid sockbuf %d", n)
		}
		if target.setters != 0 {
			t.Errorf("invalid request %d changed the socket", n)
		}
	}
}

type testBufferTarget struct {
	setters           int
	receive, send     int
	readErr, writeErr error
	controlErr        error
}

func (s *testBufferTarget) SetReadBuffer(n int) error {
	s.setters++
	s.receive = n
	return s.readErr
}

func (s *testBufferTarget) SetWriteBuffer(n int) error {
	s.setters++
	s.send = n
	return s.writeErr
}

func (s *testBufferTarget) Control(f func(net.PacketConn) error) error {
	if s.controlErr != nil {
		return s.controlErr
	}
	return f(struct{ net.PacketConn }{}) // non-UDP transport
}

func TestConfigureSocketBuffers(t *testing.T) {
	const size = 4 << 20
	var target testBufferTarget
	if err := ConfigureSocketBuffers(&target, size); err != nil {
		t.Fatal(err)
	}
	if target.setters != 2 || target.receive != size || target.send != size {
		t.Fatalf("explicit size not applied to both buffers: %+v", target)
	}

	target.readErr = errors.New("read failed")
	target.writeErr = errors.New("write failed")
	err := ConfigureSocketBuffers(&target, size)
	if !errors.Is(err, target.readErr) || !errors.Is(err, target.writeErr) ||
		!strings.Contains(err.Error(), "SetReadBuffer") || !strings.Contains(err.Error(), "SetWriteBuffer") {
		t.Fatalf("missing setter error or context: %v", err)
	}
}

func TestNonUDPSocketBufferResourceLimit(t *testing.T) {
	limit := syscall.ENOBUFS
	if runtime.GOOS == "windows" {
		limit = syscall.Errno(10055)
	}
	buf := captureSocketBufferLog(t)
	for _, name := range []string{"SetReadBuffer", "SetWriteBuffer"} {
		prefix := "warning: " + name + " requested=8388608, "
		for _, tc := range []struct {
			secondErr, want error
			wantLog         string
		}{
			{nil, nil, prefix + "accepted fallback=4194304 bytes\n"},
			{limit, nil, prefix + "retaining existing buffer: " + limit.Error() + "\n"},
			{net.ErrClosed, net.ErrClosed, ""},
		} {
			buf.Reset()
			calls := 0
			_, err := setSocketBuffer(name, func(n int) error {
				calls++
				switch {
				case calls == 1 && n == 8<<20:
					return &net.OpError{Op: "setsockopt", Err: limit}
				case calls == 2 && n == 4<<20:
					return tc.secondErr
				default:
					t.Fatalf("unexpected attempt %d for %d bytes", calls, n)
					return nil
				}
			}, DefaultClientSockBuf, false)
			if calls != 2 || !errors.Is(err, tc.want) {
				t.Fatalf("%s fallback error %v: got %v after %d attempts", name, tc.secondErr, err, calls)
			}
			if got := buf.String(); got != tc.wantLog {
				t.Errorf("%s fallback log %q, want %q", name, got, tc.wantLog)
			}
		}
	}
}

func TestUDPBufferBackoff(t *testing.T) {
	limit := syscall.ENOBUFS
	if runtime.GOOS == "windows" {
		limit = syscall.Errno(10055)
	}
	buf := captureSocketBufferLog(t)
	for _, tc := range []struct {
		name       string
		start      int
		calls      []int
		last, want error
		log        string
	}{
		{"back off below 4 MiB", 8 << 20, []int{8 << 20, 4 << 20, 2 << 20}, nil, nil, "accepted fallback=2097152"},
		{"bounded retries", 256 << 10, []int{256 << 10, 128 << 10, 64 << 10}, limit, nil, "retaining existing buffer"},
		{"small request", 8192, []int{8192}, limit, nil, "retaining existing buffer"},
		{"fatal during retry", 512 << 10, []int{512 << 10, 256 << 10}, net.ErrClosed, net.ErrClosed, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			var calls []int
			_, err := setSocketBuffer("SetReadBuffer", func(n int) error {
				calls = append(calls, n)
				if len(calls) >= len(tc.calls) {
					return tc.last
				}
				return &net.OpError{Op: "setsockopt", Err: limit}
			}, tc.start, true)
			if !slices.Equal(calls, tc.calls) || !errors.Is(err, tc.want) || !strings.Contains(buf.String(), tc.log) {
				t.Fatalf("calls=%v err=%v log=%q", calls, err, buf)
			}
			if strings.Contains(buf.String(), "warning:") != (tc.last == limit) {
				t.Errorf("unexpected diagnostic %q", buf)
			}
		})
	}
}

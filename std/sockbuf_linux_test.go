package std

import (
	"errors"
	"math"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

// Record the actual setter arguments. Linux also clamps oversized requests
// silently, so a successful readback alone cannot prove that we adapted.
type recordingBufferTarget struct {
	socketBufferTarget
	read, write int
}

func (t *recordingBufferTarget) SetReadBuffer(n int) error {
	t.read = n
	return t.socketBufferTarget.SetReadBuffer(n)
}

func (t *recordingBufferTarget) SetWriteBuffer(n int) error {
	t.write = n
	return t.socketBufferTarget.SetWriteBuffer(n)
}

func TestSocketBufferUDPReadback(t *testing.T) {
	lis, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	session, err := kcp.DialWithOptions(lis.Addr().String(), nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	// Use the actual network namespace. CI must not raise sysctls to make
	// a fixed-sized request pass.
	expected := func(name string, requested int) (size int, known bool) {
		data, err := os.ReadFile("/proc/sys/net/core/" + name)
		if err != nil {
			return requested, false
		}
		n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
		if err != nil || n == 0 {
			return requested, false
		}
		return int(min(uint64(requested), n)), true
	}
	buf := captureSocketBufferLog(t)
	readback := regexp.MustCompile(`requested=([0-9]+) SO_RCVBUF=([1-9][0-9]*) SO_SNDBUF=([1-9][0-9]*)`)
	for _, socket := range []socketBufferTarget{lis, session} {
		for _, request := range []int{DefaultClientSockBuf, 4 << 20, 64 << 10} {
			buf.Reset()
			target := &recordingBufferTarget{socketBufferTarget: socket}
			budget, err := ConfigureSocketBuffersWithBudget(target, request)
			if err != nil {
				t.Fatal(err)
			}
			match := readback.FindStringSubmatch(buf.String())
			if match == nil || match[1] != strconv.Itoa(request) || strings.Contains(buf.String(), "warning:") {
				t.Errorf("%T unexpected buffer log: %s", socket, buf)
				continue
			}
			minBuf := math.MaxInt
			for i, name := range []string{"rmem_max", "wmem_max"} {
				want, known := expected(name, request)
				if got := []int{target.read, target.write}[i]; got != want {
					t.Errorf("%T %s request=%d: setter got %d, want %d", socket, name, request, got, want)
				}
				raw, err := strconv.Atoi(match[i+2])
				minBuf = min(minBuf, raw/2)
				if err != nil || (known && raw/2 < want) {
					t.Errorf("%T %s: kernel returned %s for %d", socket, name, match[i+2], want)
				}
			}
			if budget != minBuf {
				t.Errorf("effective budget=%d want %d", budget, minBuf)
			}
			t.Logf("%T %s", socket, strings.TrimSpace(buf.String()))
		}
	}
}

func TestLinuxBufferSizes(t *testing.T) {
	for _, tt := range []struct {
		name, readMax, writeMax string
		request, read, write    int
	}{
		{"asymmetric", " 4194304\n", "1048576\n", 8 << 20, 4 << 20, 1 << 20},
		{"small user limit", "4194304", "1048576", 65536, 65536, 65536},
		{"send only", "16777216", "212992", 8 << 20, 8 << 20, 212992},
		{"receive only", "524288", "67108864", 4 << 20, 524288, 4 << 20},
		{"missing receive", "", "204800", 8 << 20, 8 << 20, 204800},
		{"invalid send", "262144", "oops", 8 << 20, 262144, 8 << 20},
		{"invalid values", "0", "-42", 8192, 8192, 8192},
		{"overflow", "4294967296", "4294967295", math.MaxInt32, math.MaxInt32 / 2, math.MaxInt32 / 2},
		{"no procfs", "", "", 4 << 20, 4 << 20, 4 << 20},
	} {
		t.Run(tt.name, func(t *testing.T) {
			core := fstest.MapFS{}
			for name, v := range map[string]string{"rmem_max": tt.readMax, "wmem_max": tt.writeMax} {
				if v != "" {
					core[name] = &fstest.MapFile{Data: []byte(v)}
				}
			}
			if r, w := linuxBufferSizes(core, tt.request); r != tt.read || w != tt.write {
				t.Errorf("got (%d,%d), want (%d,%d)", r, w, tt.read, tt.write)
			}
		})
	}
}

func TestSocketBufferEffectiveSizes(t *testing.T) {
	buf := captureSocketBufferLog(t)
	for _, tt := range []struct {
		requested, receive, send int
		want                     string
	}{
		{8192, 16384, 16384, "effective_rcv=8192 effective_snd=8192"},
		{1, 2304, 4608, "effective_rcv=1152 effective_snd=2304"},
		{8192, 8192, 16384, "effective_rcv=4096 effective_snd=8192"},
		{8192, 16384, 8192, "effective_rcv=8192 effective_snd=4096"},
		{math.MaxInt32, math.MaxInt32 - 1, math.MaxInt32 - 1, "effective_rcv=1073741823 effective_snd=1073741823"},
	} {
		buf.Reset()
		logSocketBuffers(&net.UDPAddr{}, tt.requested, tt.receive, tt.send)
		if !strings.Contains(buf.String(), tt.want) || strings.Contains(buf.String(), "warning:") {
			t.Errorf("unexpected readback for %+v: %s", tt, buf)
		}
	}
}

func TestSocketBufferReadbackAdvisory(t *testing.T) {
	buf := captureSocketBufferLog(t)
	var target testBufferTarget
	if err := ConfigureSocketBuffers(&target, 4096); err != nil || buf.Len() != 0 {
		t.Fatalf("unexpected non-UDP readback: %v %s", err, buf)
	}
	target.controlErr = errors.New("control failed")
	if err := ConfigureSocketBuffers(&target, 4096); err != nil || !strings.Contains(buf.String(), "control failed") {
		t.Fatalf("expected advisory readback failure: %v %s", err, buf)
	}
}

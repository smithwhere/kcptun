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

	kcp "github.com/xtaci/kcp-go/v5"
)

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

	buf := captureSocketBufferLog(t)
	readback := regexp.MustCompile(`requested=8388608 SO_RCVBUF=([1-9][0-9]*) SO_SNDBUF=([1-9][0-9]*)`)
	for _, socket := range []socketBufferTarget{lis, session} {
		buf.Reset()
		if err := ConfigureSocketBuffers(socket, DefaultClientSockBuf); err != nil {
			t.Fatal(err)
		}
		match := readback.FindStringSubmatch(buf.String())
		if match == nil {
			t.Fatalf("%T missing kernel buffer sizes: %s", socket, buf)
		}
		if os.Getenv("KCPTUN_REQUIRE_DEFAULT_SOCKBUF") == "1" {
			for _, value := range match[1:] {
				raw, err := strconv.Atoi(value)
				if err != nil || raw/2 < DefaultClientSockBuf {
					t.Fatalf("%T did not receive the requested buffers: %s", socket, buf)
				}
			}
			t.Logf("%T %s", socket, match[0])
		}
	}
}

func TestSocketBufferCaps(t *testing.T) {
	buf := captureSocketBufferLog(t)
	for _, tt := range []struct {
		requested, receive, send int
		readCap, writeCap        bool
	}{
		{8192, 16384, 16384, false, false},
		{1, 2304, 4608, false, false}, // kernel minimums
		{8192, 8192, 16384, true, false},
		{8192, 16384, 8192, false, true},
		{math.MaxInt32, math.MaxInt32 - 1, math.MaxInt32 - 1, true, true},
	} {
		buf.Reset()
		logSocketBuffers(&net.UDPAddr{}, tt.requested, tt.receive, tt.send)
		if strings.Contains(buf.String(), "net.core.rmem_max") != tt.readCap ||
			strings.Contains(buf.String(), "net.core.wmem_max") != tt.writeCap {
			t.Errorf("unexpected cap warning for %+v: %s", tt, buf)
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

func TestClientSocketDefaultsPreserveCapacity(t *testing.T) {
	for _, row := range [][3]int{{4, 4, 4}, {1, 1, 4}, {4, 8, 8}, {6, 4, 6}, {32, 32, 8}} {
		if got := defaultForLimits(row[0]<<20, row[1]<<20); got != row[2]<<20 {
			t.Fatalf("limits %v: got %d", row, got)
		}
	}
}

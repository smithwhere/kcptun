//go:build linux

package tcpraw

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"testing/synctest"
)

func TestFlowPendingReportsDrop(t *testing.T) {
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	c := &tcpConn{listener: l, die: make(chan struct{}), flowTable: make(map[string]*tcpFlow)}
	defer c.Close()
	for i := uint64(1); i <= 3; i++ {
		n, err := c.WriteTo([]byte("unsent"), l.Addr())
		if _, pending := err.(interface{ RawTCPFlowPending() }); !pending || n != 0 || c.FlowDrops() != i {
			t.Fatalf("n=%d err=%v drops=%d", n, err, c.FlowDrops())
		}
	}
}

func TestLastCaptureFailureWakesReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		defer log.SetOutput(log.Writer())
		log.SetOutput(&logs)
		c := &tcpConn{
			die:           make(chan struct{}),
			captureFailed: make(chan struct{}),
			chMessage:     make(chan message, 1),
		}
		c.captures.Store(2)
		addr := &net.IPAddr{IP: net.IPv4(127, 0, 0, 1)}
		c.captureFailure(addr, errors.New("first interface stopped"))
		if !strings.Contains(logs.String(), "first interface stopped") {
			t.Fatal("missing partial capture failure diagnostic")
		}
		c.chMessage <- message{bts: []byte("ok"), addr: addr}
		if n, _, err := c.ReadFrom(make([]byte, 2)); n != 2 || err != nil {
			t.Fatalf("surviving interface read n=%d err=%v", n, err)
		}

		results := make(chan error, 4)
		for range cap(results) {
			go func() {
				_, _, err := c.ReadFrom(nil)
				results <- err
			}()
		}
		synctest.Wait()
		last := errors.New("last interface stopped")
		c.captureFailure(addr, last)
		for range cap(results) {
			if err := <-results; !errors.Is(err, last) {
				t.Fatalf("blocked read: %v", err)
			}
		}
		if _, _, err := c.ReadFrom(nil); !errors.Is(err, last) {
			t.Fatalf("later read: %v", err)
		}
		if _, err := c.WriteTo(nil, addr); !errors.Is(err, last) {
			t.Fatalf("later write: %v", err)
		}
	})
}

func TestCaptureCloseIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	c := &tcpConn{die: make(chan struct{}), captureFailed: make(chan struct{})}
	c.captures.Store(2)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c.captureFailure(&net.IPAddr{}, net.ErrClosed)
	c.captureFailure(&net.IPAddr{}, net.ErrClosed)
	if _, _, err := c.ReadFrom(nil); !errors.Is(err, io.EOF) || c.captureErr != nil || logs.Len() != 0 {
		t.Fatalf("close returned %v, capture failure %v, logs %q", err, c.captureErr, &logs)
	}
}

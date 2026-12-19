package main

import (
	"bytes"
	"errors"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

func TestServeListenerReturnsErrorAfterClose(t *testing.T) {
	lis, err := kcp.ListenWithOptions("127.0.0.1:0", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	done := make(chan error, 1)
	go func() { done <- serveListener(lis, nil, &Config{}, &wg) }()
	lis.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("listener failure not reported")
		}
	case <-time.After(time.Second):
		t.Fatal("listener did not stop")
	}
	wg.Wait()
}

type listenerProbe struct {
	net.PacketConn
	readErr error
	dscp    []int
}

func (p *listenerProbe) ReadFrom([]byte) (int, net.Addr, error) { return 0, nil, p.readErr }
func (p *listenerProbe) LocalAddr() net.Addr                    { return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func (p *listenerProbe) SetDSCP(n int) error {
	p.dscp = append(p.dscp, n)
	return errors.New("DSCP unavailable")
}

func TestListenerDSCPAndReadError(t *testing.T) {
	var output bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&output)
	for _, dscp := range []int{0, 46} {
		output.Reset()
		probe := &listenerProbe{readErr: errors.New("test read failure")}
		lis, err := kcp.ServeConn(nil, 0, 0, probe)
		if err != nil {
			t.Fatal(err)
		}
		var cfg Config
		cfg.DSCP = dscp
		var wg sync.WaitGroup
		wg.Add(1)
		err = serveListener(lis, nil, &cfg, &wg)
		lis.Close()
		wg.Wait()
		if !errors.Is(err, probe.readErr) || !strings.Contains(output.String(), probe.readErr.Error()) {
			t.Fatalf("lost listener error: %v, %q", err, output.String())
		}
		warned := strings.Contains(output.String(), "SetDSCP: DSCP unavailable")
		if dscp == 0 && (len(probe.dscp) != 0 || warned) {
			t.Fatal("default DSCP probed an optional socket capability")
		}
		if dscp != 0 && (len(probe.dscp) != 1 || probe.dscp[0] != dscp || !warned) {
			t.Fatal("explicit DSCP request or diagnostic lost")
		}
	}
}

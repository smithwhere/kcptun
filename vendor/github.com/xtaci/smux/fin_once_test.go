package smux

import (
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// A successful CloseWrite has already queued the ordered FIN. Closing the
// read half must still release the stream without queueing a second FIN.
type finCounter struct {
	net.Conn
	fins             atomic.Int32
	started, release chan struct{}
}

func (c *finCounter) Write(p []byte) (int, error) {
	if len(p) >= headerSize && p[1] == cmdFIN {
		if c.fins.Add(1) == 1 && c.started != nil {
			close(c.started)
			<-c.release
		}
	}
	return len(p), nil
}

func TestDuplicateCloseWriteDoesNotWaitForBlockedFIN(t *testing.T) {
	for _, ver := range []int{1, 2} {
		a, b := net.Pipe()
		defer b.Close()
		c := &finCounter{Conn: a, started: make(chan struct{}), release: make(chan struct{})}
		cfg := DefaultConfig()
		cfg.Version, cfg.KeepAliveDisabled = ver, true
		session, err := Client(c, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		st, err := session.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		first, duplicate := make(chan error, 1), make(chan error, 1)
		go func() { first <- st.CloseWrite() }()
		select {
		case <-c.started:
		case <-time.After(time.Second):
			close(c.release)
			t.Fatal("FIN did not reach the sender")
		}
		go func() { duplicate <- st.CloseWrite() }()
		select {
		case err := <-duplicate:
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("duplicate CloseWrite returned %v", err)
			}
		case <-time.After(time.Second):
			t.Error("duplicate CloseWrite waited for the first FIN")
		}
		full := make(chan error, 1)
		go func() { full <- st.Close() }()
		<-st.GetDieCh()
		close(c.release)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if err := <-full; err != nil {
			t.Fatal(err)
		}
		if c.fins.Load() != 1 || session.NumStreams() != 0 {
			t.Fatalf("v%d: %d FINs, retained %d streams", ver, c.fins.Load(), session.NumStreams())
		}
	}
}

func TestSingleFINOnStreamClose(t *testing.T) {
	for _, ver := range []int{1, 2} {
		for _, half := range []bool{false, true} {
			a, b := net.Pipe()
			defer b.Close()
			c := &finCounter{Conn: a}
			cfg := DefaultConfig()
			cfg.Version, cfg.KeepAliveDisabled = ver, true
			session, err := Client(c, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			st, err := session.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			if half {
				if err := st.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				if n := session.NumStreams(); n != 1 {
					t.Fatal("read half removed", n)
				}
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if c.fins.Load() != 1 || session.NumStreams() != 0 {
				t.Errorf("v%d half=%t: sent %d FINs, retained %d streams", ver, half, c.fins.Load(), session.NumStreams())
			}
		}
	}
}

func TestConcurrentStreamCloseSendsOneFIN(t *testing.T) {
	for _, ver := range []int{1, 2} {
		a, b := net.Pipe()
		defer b.Close()
		c := &finCounter{Conn: a}
		cfg := DefaultConfig()
		cfg.Version, cfg.KeepAliveDisabled = ver, true
		session, err := Client(c, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		for i := 0; i < 32; i++ {
			st, err := session.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			done := make(chan error, 4)
			for _, closeFunc := range []func() error{st.Close, st.CloseWrite, st.Close, st.CloseWrite} {
				go func(f func() error) { <-start; done <- f() }(closeFunc)
			}
			close(start)
			for j := 0; j < 4; j++ {
				if err := <-done; err != nil && !errors.Is(err, io.ErrClosedPipe) {
					t.Fatal(err)
				}
			}
			if c.fins.Load() != int32(i+1) || session.NumStreams() != 0 {
				t.Fatalf("v%d: %d FINs on %d streams, retained %d", ver, c.fins.Load(), i+1, session.NumStreams())
			}
		}
	}
}

func TestCloseAfterFINTimeout(t *testing.T) {
	for _, started := range []bool{false, true} {
		sess := &Session{config: DefaultConfig(), shaper: make(chan writeRequest, 1)}
		st := &streamHandle{newStream(3, 1024, sess)}
		sess.streams = map[uint32]*stream{st.id: st.stream}
		// Simulate the two possible results of a timed out CloseWrite.
		close(st.chWriteClosed)
		st.finStarted, st.finErr = started, ErrTimeout
		done := make(chan error, 1)
		go func() { done <- st.Close() }()
		select {
		case req := <-sess.shaper:
			req.state.Store(1)
			req.result <- writeResult{}
			if started || req.frame.cmd != cmdFIN || req.frame.sid != st.id {
				t.Fatal("unexpected FIN retry")
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		case err := <-done:
			if !started || !errors.Is(err, ErrTimeout) {
				t.Fatalf("started=%v: missing retry or in-flight error: %v", started, err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close blocked after FIN timeout")
		}
		if len(sess.streams) != 0 {
			t.Fatal("retained a closed stream")
		}
	}
}

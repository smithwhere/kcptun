package smux

import (
	"io"
	"net"
	"testing"
)

func TestAcceptKeepsFirstCloseCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(*Session)
		want  error
	}{
		{"local", func(s *Session) { s.Close() }, io.ErrClosedPipe},
		{"read", func(s *Session) { s.notifyReadError(io.ErrUnexpectedEOF) }, io.ErrUnexpectedEOF},
		{"write", func(s *Session) { s.notifyWriteError(io.ErrShortWrite) }, io.ErrShortWrite},
		{"protocol", func(s *Session) { s.notifyProtoError(ErrInvalidProtocol) }, ErrInvalidProtocol},
		{"idle", (*Session).expireKeepalive, ErrIdleTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			cfg := DefaultConfig()
			cfg.KeepAliveDisabled = true
			s, err := Server(a, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			tc.close(s)
			// The shutdown read and a subsequent timeout must not mask the cause.
			s.notifyReadError(io.ErrClosedPipe)
			s.expireKeepalive()
			if _, err := s.AcceptStream(); err != tc.want {
				t.Fatalf("accepted error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestKeepaliveExpiryWithActiveStream(t *testing.T) {
	a, b := net.Pipe()
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	server, err := Server(a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := Client(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	out, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	in, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	server.expireKeepalive()
	if _, err := server.AcceptStream(); err != ErrTimeout {
		t.Fatalf("timeout with active stream: got %v, want %v", err, ErrTimeout)
	}
}

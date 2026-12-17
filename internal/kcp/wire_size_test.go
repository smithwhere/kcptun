package kcp

import (
	"bytes"
	"net"
	"testing"
)

func TestInputWireSize(t *testing.T) {
	key := make([]byte, 16)
	aes, err := NewAESBlockCrypt(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := NewAESGCMCrypt(key)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		block  BlockCrypt
		header int
	}{
		{"plain", nil, 0},
		{"AES", aes, cryptHeaderSize},
		{"AES-GCM", gcm, gcm.(*aeadCrypt).NonceSize()},
	} {
		// Capture the actual outgoing packet, including any authentication tag.
		out := new(packetRecorder)
		tx := &UDPSession{
			conn: out, block: tc.block, kcp: NewKCP(1, nil), postDone: make(chan struct{}),
			chPostProcessing: make(chan sendRequest, 1),
		}
		seg := segment{conv: 1, cmd: IKCP_CMD_PUSH, wnd: 128, data: []byte("payload")}
		buf := defaultBufferPool.Get()[:tc.header+IKCP_OVERHEAD+len(seg.data)]
		copy(seg.encode(buf[tc.header:]), seg.data)
		tx.chPostProcessing <- sendRequest{buffer: buf}
		close(tx.chPostProcessing)
		tx.postProcess()
		if len(out.packets) != 1 {
			t.Fatalf("%s sent %d packets, want 1", tc.name, len(out.packets))
		}
		wire := out.packets[0]
		for _, path := range []string{"session", "listener"} {
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				s := &UDPSession{block: tc.block, kcp: NewKCP(1, nil)}
				input := s.packetInput
				if path == "listener" {
					addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
					l := &Listener{block: tc.block, sessions: map[string]*UDPSession{addr.String(): s}}
					input = func(b []byte) { l.packetInput(b, addr) }
				}
				before := DefaultSnmp.Copy()
				if tc.block != nil {
					bad := bytes.Clone(wire)
					bad[len(bad)-1] ^= 1
					input(bad)
					after := DefaultSnmp.Copy()
					if after.InCsumErrors-before.InCsumErrors != 1 || after.InBytes != before.InBytes || after.InPkts != before.InPkts {
						t.Fatal("corrupt packet must count only as a checksum error")
					}
				}
				input(bytes.Clone(wire))
				after := DefaultSnmp.Copy()
				if n := after.InBytes - before.InBytes; n != uint64(len(wire)) || after.InPkts-before.InPkts != 1 {
					t.Fatalf("counted %d bytes in %d packets, want %d in 1", n, after.InPkts-before.InPkts, len(wire))
				}
				if s.kcp.PeekSize() != len(seg.data) {
					t.Fatal("missing payload")
				}
			})
		}
	}
}

package std

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"net"
	"testing"

	"github.com/golang/snappy"
)

type chunkSink struct {
	net.Conn
	buf     bytes.Buffer
	vectors int
	failAt  int
	err     error
}

func (s *chunkSink) Write(p []byte) (int, error) { return s.buf.Write(p) }
func (s *chunkSink) WriteBuffers(v [][]byte) (int, error) {
	s.vectors++
	if len(v) != 2 {
		return 0, errors.New("expected header and data")
	}
	if s.vectors == s.failAt {
		return len(v[0]), s.err
	}
	n := 0
	for _, p := range v {
		n += len(p)
		s.buf.Write(p)
	}
	return n, nil
}

func TestCompStreamVectorWireFormat(t *testing.T) {
	raw := make([]byte, 2*65536+117)
	rand.New(rand.NewSource(3)).Read(raw)
	var ref bytes.Buffer
	w := snappy.NewWriter(&ref)
	dst := new(chunkSink)
	stream := NewCompStream(dst)
	for _, p := range [][]byte{raw, bytes.Repeat([]byte("a"), 8192), raw[:19]} {
		if _, err := w.Write(p); err != nil {
			t.Fatal(err)
		}
		if n, err := stream.Write(p); n != len(p) || err != nil {
			t.Fatal(n, err)
		}
		if !bytes.Equal(ref.Bytes(), dst.buf.Bytes()) {
			t.Fatal("wire bytes differ after Write")
		}
	}
	if dst.vectors != 4 {
		t.Fatal("vector count", dst.vectors)
	}
}
func TestCompStreamVectorFailureDoesNotReplay(t *testing.T) {
	raw := make([]byte, 2*65536)
	rand.New(rand.NewSource(3)).Read(raw)
	for _, cause := range []error{nil, io.ErrClosedPipe} {
		dst := &chunkSink{failAt: 2, err: cause}
		stream := NewCompStream(dst)
		want := cause
		if want == nil {
			want = io.ErrShortWrite
		}
		for _, size := range []int{65536, 0} {
			n, err := stream.Write(raw)
			if !errors.Is(err, want) || n != size || dst.vectors != 2 {
				t.Fatal(n, err, dst.vectors)
			}
		}
	}
}

package std

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"testing"

	"github.com/golang/snappy"
)

type chunkConn struct {
	net.Conn
	wire                    bytes.Buffer
	writes, vectors, failAt int
	short                   bool
}

func (c *chunkConn) Write(p []byte) (int, error) {
	c.writes++
	if c.writes == c.failAt {
		return 0, errCompressedWrite
	}
	return c.wire.Write(p)
}

func (c *chunkConn) WriteBuffers(v [][]byte) (int, error) {
	c.vectors++
	if c.short {
		return len(v[0]), nil
	}
	n := 0
	for _, p := range v {
		c.wire.Write(p)
		n += len(p)
	}
	return n, nil
}

func TestCompStreamBatchWire(t *testing.T) {
	dst := new(chunkConn)
	stream := NewCompStream(dst)
	var wire bytes.Buffer
	ref := snappy.NewWriter(&wire)
	data := make([]byte, 65536)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	// Compare after every write, including a small compressed chunk,
	// subsequent uncompressed headers and the single-block boundary.
	for i, p := range [][]byte{data[:8192], data[:1], nil, make([]byte, 32), data, make([]byte, 65537), data[:64]} {
		if _, err := ref.Write(p); err != nil {
			t.Fatal(err)
		}
		if n, err := stream.Write(p); err != nil || n != len(p) {
			t.Fatalf("write %d = %d, %v", i, n, err)
		}
		if !bytes.Equal(dst.wire.Bytes(), wire.Bytes()) {
			t.Fatalf("write %d changed or deferred Snappy bytes", i)
		}
		if i == 0 && (dst.vectors != 1 || dst.writes != 0) {
			t.Fatalf("first chunk used %d vectors and %d direct writes", dst.vectors, dst.writes)
		}
	}
}

func TestCompStreamBatchErrors(t *testing.T) {
	t.Run("short vector", func(t *testing.T) {
		dst := &chunkConn{short: true}
		stream := NewCompStream(dst)
		for range 2 {
			if n, err := stream.Write([]byte("abc")); n != 0 || !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("write = %d, %v", n, err)
			}
		}
		if dst.vectors != 1 {
			t.Fatal("retried a partially written chunk")
		}
	})
	t.Run("standalone prefix", func(t *testing.T) {
		dst := &chunkConn{failAt: 1}
		stream := NewCompStream(dst)
		if _, err := stream.Write([]byte("abc")); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if n, err := stream.Write(make([]byte, 32)); n != 0 || !errors.Is(err, errCompressedWrite) {
				t.Fatalf("write = %d, %v", n, err)
			}
		}
		if dst.writes != 1 {
			t.Fatal("retried a failed prefix")
		}
	})
	t.Run("multi-block", func(t *testing.T) {
		stream := NewCompStream(&chunkConn{failAt: 2})
		if n, err := stream.Write(make([]byte, 131072)); n != 65536 || !errors.Is(err, errCompressedWrite) {
			t.Fatalf("write = %d, %v", n, err)
		}
	})
}

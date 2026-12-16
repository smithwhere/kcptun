// The MIT License (MIT)
//
// # Copyright (c) 2016 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package std

import (
	"io"
	"net"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/pkg/errors"
)

// CompStream is a net.Conn wrapper that compresses data using snappy
type CompStream struct {
	conn     net.Conn
	w        *snappy.Writer
	batch    *chunkWriter
	writeErr error
	r        *snappy.Reader
	readMu   sync.Mutex
	writeMu  sync.Mutex
}

func (c *CompStream) Read(p []byte) (n int, err error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	return c.r.Read(p)
}

func (c *CompStream) Write(p []byte) (n int, err error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if c.batch != nil {
		// Only defer bytes within one Snappy block. For larger writes
		// Snappy reports the number of complete blocks on failure.
		c.batch.join = len(p) <= 64<<10
	}
	n, err = c.w.Write(p)
	if err != nil {
		return n, errors.WithStack(err)
	}
	if c.batch != nil && c.batch.n != 0 {
		if err := c.batch.flush(); err != nil {
			// Snappy already accepted the prefix. Preserve the error for
			// subsequent writes just as it would for a direct write.
			c.writeErr = errors.WithStack(err)
			return 0, c.writeErr
		}
	}
	return n, nil
}

func (c *CompStream) Close() error {
	return c.conn.Close()
}

func (c *CompStream) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *CompStream) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *CompStream) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *CompStream) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *CompStream) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

type vectorWriter interface {
	io.Writer
	WriteBuffers([][]byte) (int, error)
}

// Snappy emits a short header and a separate body for incompressible input.
// Feed both to KCP in one operation without copying the body. A standalone
// short write is flushed before CompStream.Write returns.
type chunkWriter struct {
	dst    vectorWriter
	join   bool
	prefix [18]byte // stream identifier (10) plus chunk header and checksum (8)
	n      int
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	if w.n != 0 {
		prefix := w.prefix[:w.n]
		w.n = 0
		n, err := w.dst.WriteBuffers([][]byte{prefix, p})
		if n != len(prefix)+len(p) && err == nil {
			err = io.ErrShortWrite
		}
		return max(0, n-len(prefix)), err
	}
	if w.join && len(p) <= len(w.prefix) {
		w.n = copy(w.prefix[:], p)
		return w.n, nil
	}
	return w.writeDirect(p)
}

func (w *chunkWriter) writeDirect(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (w *chunkWriter) flush() error {
	p := w.prefix[:w.n]
	w.n = 0
	_, err := w.writeDirect(p)
	return err
}

// NewCompStream creates a new stream that compresses data using snappy
func NewCompStream(conn net.Conn) *CompStream {
	c := &CompStream{conn: conn, r: snappy.NewReader(conn)}
	if dst, ok := conn.(vectorWriter); ok {
		c.batch = &chunkWriter{dst: dst}
		c.w = snappy.NewWriter(c.batch)
	} else {
		c.w = snappy.NewWriter(conn)
	}
	return c
}

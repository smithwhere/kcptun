// The MIT License (MIT)
//
// # Copyright (c) 2015 xtaci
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

package kcp

import (
	"errors"
	"sync"
)

// pre-allocated error to avoid repeated allocations
var errBufferSizeMismatch = errors.New("buffer size mismatch")

// A system-wide packet buffer shared among sending, receiving and FEC
// to mitigate high-frequency memory allocation of packets.
var defaultBufferPool = bufferPool{
	xmitBuf: sync.Pool{New: func() any { return new([mtuLimit]byte) }},
}

type bufferPool struct {
	xmitBuf sync.Pool
}

// Get retrieves a full-sized packet buffer.
func (bp *bufferPool) Get() []byte {
	return bp.xmitBuf.Get().(*[mtuLimit]byte)[:]
}

// Put stores an array pointer so passing a slice header through sync.Pool's
// interface does not allocate on every packet.
func (bp *bufferPool) Put(buf []byte) error {
	if cap(buf) != mtuLimit {
		return errBufferSizeMismatch
	}
	bp.xmitBuf.Put((*[mtuLimit]byte)(buf[:mtuLimit]))
	return nil
}

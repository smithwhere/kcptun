// The MIT License (MIT)
//
// Copyright (c) 2015 xtaci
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

//go:build linux

package kcp

import (
	"encoding/binary"
	"net"
	"sync/atomic"

	"github.com/pkg/errors"
	"golang.org/x/net/ipv4"
	"golang.org/x/sys/unix"
)

const (
	batchSize = 256
)

// SO_RXQ_OVFL is optional. If unavailable, keep receiving without ancillary data.
func enableRecvDrops(conn net.PacketConn) bool {
	udp, ok := conn.(udpConn)
	if !ok {
		return false
	}
	raw, err := udp.SyscallConn()
	if err != nil {
		return false
	}
	var enabled bool
	err = raw.Control(func(fd uintptr) {
		enabled = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RXQ_OVFL, 1) == nil
	})
	return err == nil && enabled
}

func newReadBatch(conn net.PacketConn) []ipv4.Message {
	msgs := make([]ipv4.Message, batchSize)
	for i := range msgs {
		msgs[i].Buffers = [][]byte{make([]byte, mtuLimit)}
	}
	if enableRecvDrops(conn) {
		// Leave space for packet info, TTL/hop limit and traffic class on
		// caller-supplied sockets. Reuse one slab across all ReadBatch calls.
		size := 3*unix.CmsgSpace(4) + unix.CmsgSpace(unix.SizeofInet6Pktinfo)
		oob := make([]byte, size*len(msgs))
		for i := range msgs {
			msgs[i].OOB = oob[:size:size]
			oob = oob[size:]
		}
	}
	return msgs
}

// Linux attaches a cumulative uint32 to subsequently received datagrams.
// Keep the previous count local to the socket's read loop, across SNMP resets.
type recvDropCounter uint32

func (prev *recvDropCounter) observe(oob []byte) {
	for len(oob) >= unix.CmsgLen(0) {
		h, data, rest, err := unix.ParseOneSocketControlMessage(oob)
		if err != nil {
			return
		}
		if h.Level == unix.SOL_SOCKET && h.Type == unix.SO_RXQ_OVFL && len(data) == 4 {
			current := recvDropCounter(binary.NativeEndian.Uint32(data))
			if delta := current - *prev; delta != 0 { // unsigned subtraction handles wraparound
				atomic.AddUint64(&DefaultSnmp.UDPRecvDrops, uint64(delta))
				*prev = current
			}
			return
		}
		oob = rest
	}
}

// ReadBatch prepares every descriptor even for a single packet. Use a
// smaller slice of the same slab for light traffic. Grow on a full read,
// and leave hysteresis before shrinking a busy receive queue.
const minReadBatch = batchSize / 4

func nextReadBatch(n, width int) int {
	if n >= width {
		return min(batchSize, 2*width)
	}
	if n <= width/4 {
		return max(minReadBatch, width/2)
	}
	return width
}

// A full read can leave the tail of a burst in a small socket queue while
// the first batch is decrypted. Try the spare half of the next batch now,
// without waiting for new traffic. Never read ahead on a borrowed socket.
func readUDPBatch(conn batchConn, msgs []ipv4.Message, width int, owned bool) (int, error) {
	n, err := conn.ReadBatch(msgs[:width], 0)
	if err != nil {
		return 0, err
	}
	if !owned || n < width || n == len(msgs) {
		return n, nil
	}
	m, err := conn.ReadBatch(msgs[n:min(2*width, len(msgs))], unix.MSG_DONTWAIT)
	if err != nil {
		// recvmmsg can return -1. Preserve the first batch even on a
		// terminal error, and report that error after delivering it.
		if errors.Is(err, unix.EAGAIN) {
			return n, nil
		}
		return n, err
	}
	return n + m, nil
}

// readLoop is the optimized version of readLoop for linux utilizing recvmmsg syscall
func (s *UDPSession) readLoop() {
	// default version
	if s.platform.batchConn == nil {
		s.defaultReadLoop()
		return
	}

	// x/net version
	var src *net.UDPAddr
	var srcStr string
	if s.remote != nil {
		if udp, ok := s.remote.(*net.UDPAddr); ok {
			src = udp
		} else {
			srcStr = s.remote.String()
		}
	}
	msgs := newReadBatch(s.conn)
	var drops recvDropCounter
	width := minReadBatch

	for {
		count, err := readUDPBatch(s.platform.batchConn, msgs, width, s.ownConn)
		width = nextReadBatch(count, width)

		if count > 0 && s.isClosed() {
			return
		}

		for i := range count {
			msg := &msgs[i]
			if msg.NN > 0 {
				drops.observe(msg.OOB[:msg.NN])
			}

			// make sure the packet is from the same source
			if src == nil && srcStr == "" { // set source address if nil
				if udp, ok := msg.Addr.(*net.UDPAddr); ok {
					src = udp
				} else {
					srcStr = msg.Addr.String()
				}
			} else if src != nil {
				udp, ok := msg.Addr.(*net.UDPAddr)
				if !ok || !sameUDPAddr(src, udp) {
					atomic.AddUint64(&DefaultSnmp.InErrs, 1)
					continue
				}
			} else if msg.Addr.String() != srcStr {
				atomic.AddUint64(&DefaultSnmp.InErrs, 1)
				continue
			}

			// source and size has validated
			s.packetInput(msg.Buffers[0][:msg.N])
		}
		if err != nil {
			s.notifyReadError(errors.WithStack(err))
			return
		}
	}
}

// monitor is the optimized version of monitor for linux utilizing recvmmsg syscall
func (l *Listener) monitor() {
	batchConn := newBatchConn(l.conn)

	// default version
	if batchConn == nil {
		l.defaultMonitor()
		return
	}

	// x/net version
	msgs := newReadBatch(l.conn)
	var drops recvDropCounter
	width := minReadBatch

	handle := func(batch []ipv4.Message) {
		for i := range batch {
			msg := &batch[i]
			if msg.NN > 0 {
				drops.observe(msg.OOB[:msg.NN])
			}
			l.packetInput(msg.Buffers[0][:msg.N], msg.Addr)
		}
	}
	for !l.monitorStopped() {
		count, err := readUDPBatch(batchConn, msgs, width, l.ownConn)
		width = nextReadBatch(count, width)
		handle(msgs[:count])
		if err != nil {
			l.notifyReadError(errors.WithStack(err))
			return
		}
		// Only pipeline a busy, owned listener. Borrowed sockets may
		// outlive the listener and have their own interruption policy.
		if l.ownConn && (count >= 16 || drops != 0) {
			l.sessionLock.RLock()
			shared := len(l.sessions) > 1
			l.sessionLock.RUnlock()
			if shared || drops != 0 {
				l.notifyReadError(errors.WithStack(readAhead(batchConn, msgs, handle)))
				return
			}
		}
	}
}

// readAhead drains UDP while one ordered consumer decrypts and processes the
// previous batch. Partition the existing receive slab and reuse a slot only
// after the consumer returns it. Drain already-read data before reporting EOF.
func readAhead(conn batchConn, msgs []ipv4.Message, handle func([]ipv4.Message)) error {
	const slots = 4
	free := make(chan []ipv4.Message, slots)
	ready := make(chan []ipv4.Message, slots)
	done := make(chan struct{})
	width := len(msgs) / slots
	for i := range slots {
		free <- msgs[i*width : (i+1)*width : (i+1)*width]
	}
	go func() {
		defer close(done)
		for b := range ready {
			handle(b)
			free <- b[:cap(b)]
		}
	}()
	for {
		b := <-free
		n, err := conn.ReadBatch(b, 0)
		if n > 0 {
			ready <- b[:n]
		}
		if err != nil {
			close(ready)
			<-done
			return err
		}
		if n == 0 {
			free <- b
		}
	}
}

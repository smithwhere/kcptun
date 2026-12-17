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

// [THE GENERALIZED DATA PIPELINE FOR KCP-GO]
//
// Outgoing Data Pipeline:                        Incoming Data Pipeline:
// Stream          (Input Data)                   Packet Network  (Network Interface Card)
//   |                                               |
//   v                                               v
// KCP Output      (Reliable Transport Layer)     Reader/Listener (Reception Queue)
//   |                                               |
//   v                                               v
// FEC Encoding    (Forward Error Correction)     Decryption      (Data Security)
//   |                                               |
//   v                                               v
// CRC32 Checksum  (Error Detection)              CRC32 Checksum  (Error Detection)
//   |                                               |
//   v                                               v
// Encryption      (Data Security)                FEC Decoding    (Forward Error Correction)
//   |                                               |
//   v                                               v
// TxQueue         (Transmission Queue)           KCP Input       (Reliable Transport Layer)
//   |                                               |
//   v                                               v
// Packet Network  (Network Transmission)         Stream          (Input Data)

package kcp

import (
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
	"golang.org/x/time/rate"
)

const (
	// 16-bytes nonce for each packet
	nonceSize = 16

	// 4-bytes packet checksum
	crcSize = 4

	// overall crypto header size
	cryptHeaderSize = nonceSize + crcSize

	// maximum packet size
	mtuLimit = 1500

	// conv field size
	convSize = 4

	// accept backlog
	acceptBacklog = 128

	// dev backlog
	devBacklog = 2048

	// max latency for consecutive FEC encoding, in millisecond
	maxFECEncodeLatency = 500

	// max batch size
	maxBatchSize = 64

	// Bound best-effort flushing if a transport blocks inside WriteTo.
	closeFlushTimeout = 100 * time.Millisecond
)

var (
	errInvalidOperation = errors.New("invalid operation")
	errTimeout          = timeoutError{}
	errNotOwner         = errors.New("not the owner of this connection")
)

// timeoutError implements net.Error
type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// sendRequest defines a write request before encoding and transmission
type sendRequest struct {
	buffer     []byte
	oob        bool
	interleave bool
	preferPair bool
}

// OOB callback function
type OOBCallBackType func([]byte)

type (
	// UDPSession defines a KCP session implemented by UDP
	UDPSession struct {
		conn    net.PacketConn // the underlying packet connection
		ownConn bool           // true if we created conn internally, false if provided by caller
		kcp     *KCP           // KCP ARQ protocol
		l       *Listener      // pointing to the Listener object if it's been accepted by a Listener
		block   BlockCrypt     // block encryption object

		// kcp receiving is based on packets
		// recvbuf turns packets into stream
		recvbuf []byte
		bufptr  []byte

		// FEC codec
		fecDecoder *fecDecoder
		fecEncoder *fecEncoder
		fecSlot    int // accepted KCP datagrams modulo the data shard count, under mu

		// settings
		remote     net.Addr   // remote peer address
		rd         ioDeadline // read deadline
		wd         ioDeadline // write deadline
		headerSize int        // the header size additional to a KCP frame
		ackNoDelay bool       // send ack immediately for each incoming packet(testing purpose)
		writeDelay bool       // delay kcp.flush() for Write() for bulk transfer
		dup        int        // duplicate udp packets(testing purpose)

		// notifications
		die          chan struct{} // notify current session has Closed
		dieOnce      sync.Once
		chReadEvent  chan struct{} // notify Read() can be called without blocking
		chWriteEvent chan struct{} // notify Write() can be called without blocking

		// socket error handling
		socketReadError      atomic.Value
		socketWriteError     atomic.Value
		chSocketReadError    chan struct{}
		chSocketWriteError   chan struct{}
		socketReadErrorOnce  sync.Once
		socketWriteErrorOnce sync.Once

		// packets waiting to be sent on wire
		chPostProcessing chan sendRequest
		postDone         chan struct{}
		stopTx           atomic.Bool

		// platform-dependent optimizations
		platform platform

		// rate limiter (bytes per second)
		rateLimiter atomic.Pointer[sendPacer]
		adaptive    *sendControl

		mu sync.Mutex

		// callbackForOOB is an optional callback for handling received out-of-band (OOB) data.
		//
		// OOB data bypasses the KCP reliable data path and is delivered unreliably.
		// The callback is invoked synchronously from the KCP input processing path.
		callbackForOOB atomic.Value
	}

	setReadBuffer interface {
		SetReadBuffer(bytes int) error
	}

	setWriteBuffer interface {
		SetWriteBuffer(bytes int) error
	}

	setDSCP interface {
		SetDSCP(int) error
	}
)

// newUDPSession create a new udp session for client or server
func newUDPSession(conv uint32, dataShards, parityShards int, l *Listener, conn net.PacketConn, ownConn bool, remote net.Addr, block BlockCrypt) *UDPSession {
	sess := new(UDPSession)
	sess.die = make(chan struct{})
	sess.chReadEvent = make(chan struct{}, 1)
	sess.chWriteEvent = make(chan struct{}, 1)
	sess.chSocketReadError = make(chan struct{})
	sess.chSocketWriteError = make(chan struct{})
	sess.chPostProcessing = make(chan sendRequest, devBacklog)
	sess.postDone = make(chan struct{})
	sess.remote = remote
	sess.conn = conn
	sess.ownConn = ownConn
	sess.l = l
	sess.block = block
	sess.recvbuf = make([]byte, mtuLimit)
	sess.initPlatform()

	// calculate additional header size introduced by encryption
	switch block := sess.block.(type) {
	case nil:
		sess.headerSize = 0
	case *aeadCrypt:
		sess.headerSize = block.NonceSize()
	default:
		sess.headerSize = cryptHeaderSize
	}

	// FEC codec initialization
	sess.fecDecoder = newFECDecoder(dataShards, parityShards)
	sess.fecEncoder = newFECEncoder(dataShards, parityShards, sess.headerSize)

	// calculate additional header size introduced by FEC
	if sess.fecEncoder != nil {
		sess.headerSize += fecHeaderSizePlus2
	}

	sess.kcp = NewKCP(conv, func(buf []byte, size int) {
		// A basic check for the minimum packet size
		if size >= IKCP_OVERHEAD {
			// make a copy
			bts := defaultBufferPool.Get()[:size+sess.headerSize]
			// copy the data to a new buffer, and reserve header space
			copy(bts[sess.headerSize:], buf)

			sess.enqueuePostProcessing(sendRequest{buffer: bts})
		}
	})

	// Set Default MTU
	if !sess.SetMtu(IKCP_MTU_DEF) {
		panic("Overhead too large")
	}

	// create post-processing goroutine
	go sess.postProcess()

	if sess.l == nil { // it's a client connection
		go sess.readLoop()
		atomic.AddUint64(&DefaultSnmp.ActiveOpens, 1)
	} else {
		atomic.AddUint64(&DefaultSnmp.PassiveOpens, 1)
	}

	// start per-session updater
	SystemTimedSched.Put(func() { sess.updateOnce(SystemTimedSched, true) }, time.Now())

	currestab := atomic.AddUint64(&DefaultSnmp.CurrEstab, 1)
	maxconn := atomic.LoadUint64(&DefaultSnmp.MaxConn)
	if currestab > maxconn {
		atomic.CompareAndSwapUint64(&DefaultSnmp.MaxConn, maxconn, currestab)
	}

	return sess
}

// Read implements net.Conn
func (s *UDPSession) Read(b []byte) (n int, err error) {
	for {
		s.mu.Lock()
		// bufptr points to the current position of recvbuf,
		// if previous 'b' is insufficient to accommodate the data, the
		// remaining data will be stored in bufptr for next read.
		if len(s.bufptr) > 0 {
			n = copy(b, s.bufptr)
			s.bufptr = s.bufptr[n:]
			s.mu.Unlock()
			atomic.AddUint64(&DefaultSnmp.BytesReceived, uint64(n))
			return n, nil
		}

		if size := s.kcp.PeekSize(); size > 0 { // peek data size from kcp
			// if 'b' is large enough to accommodate the data, read directly
			// from kcp.recv() to 'b', like 'DMA'.
			if len(b) >= size {
				s.kcp.Recv(b)
				s.mu.Unlock()
				atomic.AddUint64(&DefaultSnmp.BytesReceived, uint64(size))
				return size, nil
			}

			// otherwise, read to recvbuf first, then copy to 'b'.
			// dynamically adjust the buffer size to the maximum of 'packet size' when necessary.
			if cap(s.recvbuf) < size {
				// usually recvbuf has a size of maximum packet size
				s.recvbuf = make([]byte, size)
			}

			// resize the length of recvbuf to match the data size
			s.recvbuf = s.recvbuf[:size]
			s.kcp.Recv(s.recvbuf)    // read data to recvbuf first
			n = copy(b, s.recvbuf)   // then copy bytes to 'b' as many as possible
			s.bufptr = s.recvbuf[n:] // pointer update

			s.mu.Unlock()
			atomic.AddUint64(&DefaultSnmp.BytesReceived, uint64(n))
			return n, nil
		}

		s.mu.Unlock()

		// if it runs here, that means we have to block the call, and wait until the
		// next data packet arrives.
		select {
		case <-s.chReadEvent:
		case <-s.rd.wait():
			return 0, errors.WithStack(errTimeout)
		case <-s.chSocketReadError:
			return 0, s.socketReadError.Load().(error)
		case <-s.die:
			return 0, errors.WithStack(io.ErrClosedPipe)
		}
	}
}

// Write implements net.Conn
func (s *UDPSession) Write(b []byte) (n int, err error) { return s.WriteBuffers([][]byte{b}) }

// WriteBuffers write a vector of byte slices to the underlying connection
func (s *UDPSession) WriteBuffers(v [][]byte) (n int, err error) {
	for {
		// check for connection close and socket error
		select {
		case <-s.chSocketWriteError:
			return 0, s.socketWriteError.Load().(error)
		case <-s.die:
			return 0, errors.WithStack(io.ErrClosedPipe)
		default:
		}

		s.mu.Lock()

		if s.isClosed() {
			s.mu.Unlock()
			return 0, errors.WithStack(io.ErrClosedPipe)
		}
		// make sure write do not overflow the max sliding window on both side
		waitsnd := s.kcp.WaitSnd()
		if waitsnd < int(s.kcp.snd_wnd) {
			// transmit all data sequentially, make sure every packet size is within 'mss'
			for _, b := range v {
				n += len(b)
				// handle each slice for packet splitting
				for {
					if len(b) <= int(s.kcp.mss) {
						s.kcp.Send(b)
						break
					} else {
						s.kcp.Send(b[:s.kcp.mss])
						b = b[s.kcp.mss:]
					}
				}
			}

			waitsnd = s.kcp.WaitSnd()
			if waitsnd >= int(s.kcp.snd_wnd) || !s.writeDelay {
				if a := s.kcp.timeouts.pacing; a != nil && a.smallFEC {
					a.probeBulkWrite(s.kcp)
				}
				// put the packets on wire immediately if the inflight window is full
				// or if we've specified write no delay(NO merging of outgoing bytes)
				// we don't have to wait until the periodical update() procedure uncorks.
				before := s.kcp.snd_nxt
				s.kcp.flush(flushEvent)
				s.checkShortWrite(n, before)
			}
			s.mu.Unlock()
			atomic.AddUint64(&DefaultSnmp.BytesSent, uint64(n))
			return n, nil
		}

		s.mu.Unlock()

		// if it runs here, that means we have to block the call, and wait until the
		// transmit buffer to become available again.
		select {
		case <-s.chWriteEvent:
		case <-s.wd.wait():
			return 0, errors.WithStack(errTimeout)
		case <-s.chSocketWriteError:
			return 0, s.socketWriteError.Load().(error)
		case <-s.die:
			return 0, errors.WithStack(io.ErrClosedPipe)
		}
	}
}

// Charge three groups of application data for each short-write
// opportunity, so tiny writes by themselves cannot keep adding parity.
// Only a PUSH actually released by this write can claim the credit.
func (s *UDPSession) checkShortWrite(n int, before uint32) {
	k := s.kcp
	a := k.timeouts.pacing
	if a == nil || !a.unlimited || a.dataShards == 0 || a.dataShards < 2*a.parityShards {
		return
	}
	// Retain a byte floor even when the configured MTU is tiny.
	budget := 3 * a.dataShards * max(512, int(k.mss))
	a.tailBytes = min(budget, a.tailBytes+n)
	if a.tailBytes == budget && n > 0 && n < int(k.mss)/2 && k.snd_nxt == before+1 && a.spacedFEC(k) {
		if s.finishFECTail(a) {
			a.tailTicks = 2
		}
	}
}

// Advance up to one group with ordinary window advertisements. An
// interleaved pair already in progress still finishes normally. WINS
// carries no stream data and elicits no ACK. Caller holds mu, so no
// other producer can spend the checked queue capacity.
func (s *UDPSession) finishFECTail(a *sendControl) bool {
	k := s.kcp
	left := a.dataShards - s.fecSlot
	if s.fecSlot == 0 || left > min(9, 3*a.parityShards) || s.dup != 0 || s.writeDelay ||
		k.interval > IKCP_INTERVAL || k.snd_queue.Len() != 0 ||
		cap(s.chPostProcessing)-len(s.chPostProcessing) < left {
		return false
	}
	a.tailBytes = 0
	// An old advertisement must never look like a connection reset
	// (SN zero) if a new conversation has reused the UDP address.
	win := segment{conv: k.conv, cmd: IKCP_CMD_WINS, sn: 1, wnd: k.wnd_unused(), una: k.rcv_nxt}
	for range left {
		win.encode(k.buffer)
		k.output(k.buffer, IKCP_OVERHEAD)
	}
	return true
}

func (s *UDPSession) isClosed() bool {
	select {
	case <-s.die:
		return true
	default:
		return false
	}
}

// Close closes the connection.
func (s *UDPSession) Close() error {
	var once bool
	s.dieOnce.Do(func() {
		// Both producers hold mu. Queue the final KCP output before publishing
		// shutdown, so the sender sees a stable queue when it starts draining.
		s.mu.Lock()
		// Close can precede the first scheduler tick. Use the same one-segment
		// initial congestion window KCP normally sets at the end of that tick.
		if s.kcp.nocwnd == 0 && s.kcp.cwnd == 0 {
			s.kcp.cwnd = 1
			s.kcp.incr = s.kcp.mss
		}
		s.kcp.timeouts = timeoutBudget{} // no subsequent update after close
		s.kcp.repairPending = false
		s.kcp.flush(IKCP_FLUSH_FULL)
		close(s.die)
		close(s.chPostProcessing)
		s.mu.Unlock()
		once = true
	})

	if !once {
		return errors.WithStack(io.ErrClosedPipe)
	}

	atomic.AddUint64(&DefaultSnmp.CurrEstab, ^uint64(0))
	s.rd.set(time.Time{})
	s.wd.set(time.Time{})

	if s.l != nil { // belongs to listener
		s.l.closeSession(s)
		return nil
	}

	if s.ownConn { // client socket close
		// Let immediately eligible packets finish. Never wait on rate credits
		// or hold mu during I/O. Closing the socket unblocks a stuck write.
		timer := time.NewTimer(closeFlushTimeout)
		defer timer.Stop()
		select {
		case <-s.postDone:
		case <-timer.C:
			s.stopTx.Store(true)
		}
		return s.conn.Close()
	}

	return nil
}

// LocalAddr returns the local network address. The Addr returned is shared by all invocations of LocalAddr, so do not modify it.
func (s *UDPSession) LocalAddr() net.Addr { return s.conn.LocalAddr() }

// RemoteAddr returns the remote network address. The Addr returned is shared by all invocations of RemoteAddr, so do not modify it.
func (s *UDPSession) RemoteAddr() net.Addr { return s.remote }

// SetDeadline sets the read and write deadlines for current and future calls.
func (s *UDPSession) SetDeadline(t time.Time) error {
	s.rd.set(t)
	s.wd.set(t)
	return nil
}

// SetReadDeadline implements the Conn SetReadDeadline method.
func (s *UDPSession) SetReadDeadline(t time.Time) error {
	s.rd.set(t)
	return nil
}

// SetWriteDeadline implements the Conn SetWriteDeadline method.
func (s *UDPSession) SetWriteDeadline(t time.Time) error {
	s.wd.set(t)
	return nil
}

// SetWriteDelay delays write for bulk transfer until the next update interval
func (s *UDPSession) SetWriteDelay(delay bool) {
	s.mu.Lock()
	s.writeDelay = delay
	s.mu.Unlock()
}

// SetWindowSize set maximum window size
func (s *UDPSession) SetWindowSize(sndwnd, rcvwnd int) {
	s.mu.Lock()
	if s.adaptive != nil && sndwnd > 0 {
		s.adaptive.endBulkProbe(time.Now())
		s.adaptive.maxWindow = 0
		if p := s.rateLimiter.Load(); p != nil && (p.shared != nil || p.packetFloor != 0) {
			s.rateLimiter.Store(&sendPacer{Limiter: p.Limiter, minCharge: p.minCharge})
		}
		s.kcp.ackBatch = 0
		s.kcp.resetTimeoutBudget()
		s.kcp.fecAckLimit = 0
	}
	s.kcp.WndSize(sndwnd, rcvwnd)
	s.mu.Unlock()
}

// SetMtu sets the maximum transmission unit(not including UDP header)
func (s *UDPSession) SetMtu(mtu int) bool {
	mtu = min(mtuLimit, mtu)

	mtu -= s.headerSize
	if aead, ok := s.block.(*aeadCrypt); ok {
		mtu -= aead.Overhead()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	ret := s.kcp.SetMtu(mtu) // kcp mtu is not including udp header
	return ret == 0
}

// Deprecated: toggles the stream mode on/off
func (s *UDPSession) SetStreamMode(enable bool) {
	s.mu.Lock()
	if enable {
		s.kcp.stream = 1
	} else {
		s.kcp.stream = 0
	}
	s.mu.Unlock()
}

// SetACKNoDelay changes ack flush option, set true to flush ack immediately,
func (s *UDPSession) SetACKNoDelay(nodelay bool) {
	s.mu.Lock()
	s.ackNoDelay = nodelay
	if nodelay {
		s.kcp.fecAckLimit = 0
	}
	s.mu.Unlock()
}

// (deprecated)
//
// SetDUP duplicates udp packets for kcp output.
func (s *UDPSession) SetDUP(dup int) {
	s.mu.Lock()
	s.dup = dup
	s.mu.Unlock()
}

// SetNoDelay calls nodelay() of kcp
// https://github.com/skywind3000/kcp/blob/master/README.en.md#protocol-configuration
func (s *UDPSession) SetNoDelay(nodelay, interval, resend, nc int) {
	s.mu.Lock()
	s.kcp.NoDelay(nodelay, interval, resend, nc)
	s.mu.Unlock()
}

// SetDSCP sets the six DSCP bits of IPv4 TOS or IPv6 Traffic Class.
//
// if the underlying connection has implemented `func SetDSCP(int) error`, SetDSCP() will invoke
// this function instead.
//
// It has no effect if it's accepted from Listener.
func (s *UDPSession) SetDSCP(dscp int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.l != nil {
		return errInvalidOperation
	}

	// interface enabled
	if ts, ok := s.conn.(setDSCP); ok {
		return ts.SetDSCP(dscp)
	}

	if nc, ok := s.conn.(net.Conn); ok {
		var succeed bool
		if err := ipv4.NewConn(nc).SetTOS(dscp << 2); err == nil {
			succeed = true
		}
		if err := ipv6.NewConn(nc).SetTrafficClass(dscp << 2); err == nil {
			succeed = true
		}

		if succeed {
			return nil
		}
	}
	return errInvalidOperation
}

// SetReadBuffer sets the socket read buffer, no effect if it's accepted from Listener
func (s *UDPSession) SetReadBuffer(bytes int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.l == nil {
		if nc, ok := s.conn.(setReadBuffer); ok {
			return nc.SetReadBuffer(bytes)
		}
	}
	return errInvalidOperation
}

// SetWriteBuffer sets the socket write buffer, no effect if it's accepted from Listener
func (s *UDPSession) SetWriteBuffer(bytes int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.l == nil {
		if nc, ok := s.conn.(setWriteBuffer); ok {
			return nc.SetWriteBuffer(bytes)
		}
	}
	return errInvalidOperation
}

// SetRateLimit sets the rate limit for this session in bytes per second,
// by setting to 0 will disable rate limiting.
func (s *UDPSession) SetRateLimit(bytesPerSecond uint32) {
	var limiter *rate.Limiter
	if bytesPerSecond == 0 {
		limiter = rate.NewLimiter(rate.Inf, maxBatchSize*mtuLimit)
	} else {
		limiter = rate.NewLimiter(rate.Limit(bytesPerSecond), maxBatchSize*mtuLimit)
	}

	s.mu.Lock()
	if s.adaptive != nil {
		s.adaptive.endBulkProbe(time.Now())
		s.adaptive.pacer = nil
		s.kcp.ackBatch = 0
		s.kcp.resetTimeoutBudget()
		s.kcp.fecAckLimit = 0
	}
	p := manualPacing{rate: bytesPerSecond, overhead: s.headerSize, limiter: limiter, queue: s.chPostProcessing}
	if aead, ok := s.block.(*aeadCrypt); ok {
		p.overhead += aead.Overhead()
	}
	if e := s.fecEncoder; e != nil {
		p.data, p.parity = e.dataShards, e.parityShards
	}
	s.kcp.setManualPacing(p)
	s.rateLimiter.Store(&sendPacer{Limiter: limiter})
	s.mu.Unlock()
}

// SetLogger configures the kcp trace logger
func (s *UDPSession) SetLogger(mask KCPLogType, logger logoutput_callback) {
	s.kcp.SetLogger(mask, logger)
}

// Control applys a procedure to the underly socket fd.
// CAUTION: BE VERY CAREFUL TO USE THIS FUNCTION, YOU MAY BREAK THE PROTOCOL.
func (s *UDPSession) Control(f func(conn net.PacketConn) error) error {
	if !s.ownConn {
		return errNotOwner
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return f(s.conn)
}

// a goroutine to handle post processing of kcp and make the critical section smaller
// pipeline for outgoing packets (from ARQ to network)
//
//	KCP output -> FEC encoding -> CRC32 integrity -> Encryption -> TxQueue
func (s *UDPSession) postProcess() {
	defer close(s.postDone)
	// Each write is synchronous. Reuse one single-buffer vector per slot
	// and grow only if the last request adds extra copies or parity.
	queue := make([]ipv4.Message, maxBatchSize)
	vectors := make([][]byte, maxBatchSize)
	for i := range queue {
		queue[i].Addr = s.remote
		queue[i].Buffers = vectors[i : i+1 : i+1]
	}
	n := 0
	enqueue := func(b []byte) {
		if n == len(queue) {
			queue = append(queue, ipv4.Message{Addr: s.remote, Buffers: make([][]byte, 1)})
		}
		queue[n].Buffers[0] = b
		n++
	}

	// Data and parity go through the same encryption and pacing path,
	// including parity released without another application write.
	seal := func(b []byte) []byte {
		switch block := s.block.(type) {
		case nil:
		case *aeadCrypt:
			nonce := b[:block.NonceSize()]
			fillRand(nonce)
			return block.Seal(nonce, nonce, b[len(nonce):], nil)
		default:
			fillRand(b[:nonceSize])
			binary.LittleEndian.PutUint32(b[nonceSize:], crc32.ChecksumIEEE(b[cryptHeaderSize:]))
			block.Encrypt(b, b)
		}
		return b
	}
	enqueueParity := func(shards [][]byte) {
		for _, shard := range shards {
			// The encoder reuses its parity storage.
			b := seal(shard)
			enqueue(append(defaultBufferPool.Get()[:0], b...))
		}
	}
	flush := func() {
		s.transmitQueue(queue[:n])
		for i := range n {
			defaultBufferPool.Put(queue[i].Buffers[0])
			queue[i].Buffers[0] = nil
		}
		n = 0
	}

	var pair fecPair
	var tail *time.Timer
	for {
		var req sendRequest
		var ok bool
		if pair.pending != nil && len(s.chPostProcessing) == 0 {
			// Only parity can wait. The last data and first repair shard
			// have already gone through transmitQueue. Reuse one timer.
			const wait = 5 * time.Millisecond
			if tail == nil {
				tail = time.NewTimer(wait)
			} else {
				tail.Reset(wait)
			}
			select {
			case req, ok = <-s.chPostProcessing:
				tail.Stop()
			case <-tail.C:
				enqueueParity(pair.takePending())
				flush()
				continue
			}
		} else {
			req, ok = <-s.chPostProcessing
		}
		if !ok {
			if pair.pending != nil {
				enqueueParity(pair.takePending())
				flush()
			}
			return
		}
		// Finish recycling any partial batch before discarding queued buffers.
		if n == 0 && s.stopTx.Load() {
			pair.takePending()
			defaultBufferPool.Put(req.buffer)
			continue
		}
		buf := req.buffer
		var ecc [][]byte
		if s.fecEncoder != nil {
			if req.oob {
				s.fecEncoder.encodeOOB(buf)
				ecc = pair.takePending()
			} else {
				queued := len(s.chPostProcessing)
				allow := req.interleave && (req.preferPair || pair.ready(currentMs(), queued, s.fecEncoder.dataShards))
				ecc = pair.encode(s.fecEncoder, buf, allow, queued > 0)
			}
		}

		buf = seal(buf)
		enqueue(buf)
		for i := 0; i < s.dup; i++ {
			enqueue(append(defaultBufferPool.Get()[:0], buf...))
		}
		enqueueParity(ecc)
		if len(s.chPostProcessing) == 0 || n >= maxBatchSize {
			flush()
		}
	}
}

// A single request can add duplicates and FEC shards before the flush
// check. Bound every batch by both the platform and pacing limits.
func (s *UDPSession) transmitQueue(queue []ipv4.Message) {
	for len(queue) > 0 && !s.stopTx.Load() && s.socketWriteError.Load() == nil {
		limiter := s.rateLimiter.Load()
		count := min(len(queue), maxBatchSize)
		paced := limiter != nil && limiter.Limit() != rate.Inf
		if paced {
			// An adaptive burst can be smaller than a full FEC batch.
			// Split at whole datagrams, including parity and duplicates.
			if packets := limiter.Burst() / mtuLimit; packets > 0 {
				count = min(count, packets)
			}
			if limiter.shared != nil {
				count = min(count, limiter.shared.Burst()/mtuLimit)
			}
		}
		batch := queue[:count]
		bytesToSend, charge := 0, 0
		for i := range batch {
			n := len(batch[i].Buffers[0])
			bytesToSend += n
			if paced {
				charge += max(n, limiter.packetFloor)
			}
		}
		if paced {
			charge = limiter.cost(charge)
			if !s.waitForPacing(limiter.Limiter, charge) {
				return
			}
			if limiter.shared != nil && !s.waitForSharedPacing(limiter.shared, charge) {
				return
			}
		}
		s.tx(batch)
		if paced && (limiter.minCharge != 0 || limiter.packetFloor != 0) {
			limiter.trimBurst(time.Now(), charge)
		}
		s.kcp.debugLog(IKCP_LOG_OUTPUT, "conv", s.kcp.conv, "datalen", bytesToSend)
		queue = queue[len(batch):]
	}
}

// A late timer can release many future reservations at once. Keep only
// one outstanding reservation per group and release it before socket I/O.
func (s *UDPSession) waitForSharedPacing(p *sharedPacer, n int) bool {
	select {
	case p.turn <- struct{}{}:
		// Already eligible packets can flush during Close.
	default:
		select {
		case p.turn <- struct{}{}:
			if s.isClosed() {
				<-p.turn
				s.stopTx.Store(true)
				return false
			}
		case <-s.die:
			s.stopTx.Store(true)
			return false
		}
	}
	defer func() { <-p.turn }()
	return s.waitForPacing(p.Limiter, n)
}

// Keep close-time flushing within the configured rate. Once a waiting
// batch is canceled, later packets cannot overtake it or wait for credit.
func (s *UDPSession) waitForPacing(limiter *rate.Limiter, n int) bool {
	now := time.Now()
	reservation := limiter.ReserveN(now, n)
	if !reservation.OK() {
		s.notifyWriteError(errors.Errorf("KCP rate limit: batch of %d bytes exceeds burst %d", n, limiter.Burst()))
		return false
	}
	if delay := reservation.DelayFrom(now); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			if !s.isClosed() {
				return true
			}
		case <-s.die:
		}
		reservation.Cancel()
		s.stopTx.Store(true)
		return false
	}
	return !s.stopTx.Load()
}

// sess update to trigger protocol
func (s *UDPSession) update() {
	s.updateOnce(SystemTimedSched, false)
}

func (s *UDPSession) updateOnce(sched *TimedSched, first bool) {
	select {
	case <-s.die:
	default:
		s.mu.Lock()
		interval := s.kcp.flush(IKCP_FLUSH_FULL)
		if s.adaptive != nil {
			s.adjustSend(time.Now())
		}
		waitsnd := s.kcp.WaitSnd()
		if waitsnd < int(s.kcp.snd_wnd) {
			s.notifyWriteEvent()
		}
		s.mu.Unlock()
		now := time.Now()
		// The first flush can precede AcceptKCP and SetNoDelay. Recheck
		// the default interval once at the earliest possible ACK tick.
		// Keep a single timer chain and preserve the original time base.
		if first && s.l != nil && interval == IKCP_INTERVAL {
			sched.Put(func() {
				if s.isClosed() {
					return
				}
				s.mu.Lock()
				tick := min(s.kcp.interval, uint32(IKCP_INTERVAL))
				s.mu.Unlock()
				sched.Put(s.update, now.Add(time.Duration(tick)*time.Millisecond))
			}, now.Add(time.Duration(ClampInterval(0))*time.Millisecond))
			return
		}
		sched.Put(s.update, now.Add(time.Duration(interval)*time.Millisecond))
	}
}

// GetConv gets conversation id of a session
func (s *UDPSession) GetConv() uint32 { return s.kcp.conv }

// GetRTO gets current rto of the session
func (s *UDPSession) GetRTO() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kcp.rx_rto
}

// GetSRTT gets current srtt of the session
func (s *UDPSession) GetSRTT() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kcp.rx_srtt
}

// GetRTTVar gets current rtt variance of the session
func (s *UDPSession) GetSRTTVar() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kcp.rx_rttvar
}

// SetOOBHandler registers a callback for receiving out-of-band (OOB) data.
//
// OOB data is delivered unreliably and bypasses the KCP reliable data path.
// The callback is invoked synchronously from the KCP input processing path.
//
// The callback MUST return quickly and MUST NOT perform any blocking operations.
// Blocking inside the callback will stall processing of all other KCP packets.
//
// Passing a nil callback unregisters the current OOB callback.
//
// OOB support requires FEC to be enabled, as the OOB packet format
// reuses the FEC header layout for demultiplexing.
func (s *UDPSession) SetOOBHandler(callback OOBCallBackType) error {
	if s.fecEncoder == nil {
		return errors.New("OOB requires FEC to be enabled")
	}
	if callback == nil {
		s.callbackForOOB.Store(OOBCallBackType(func([]byte) {}))
		return nil
	}
	s.callbackForOOB.Store(callback)
	return nil
}

// GetOOBMaxSize returns the maximum payload size for an OOB packet.
//
// The returned value is the maximum number of bytes that can be carried as
// OOB data in a single packet, based on the current MTU and protocol layout.
//
// If FEC is not enabled, OOB is unsupported and this function returns 0.
func (s *UDPSession) GetOOBMaxSize() int {
	if s.fecEncoder == nil {
		return 0
	}
	// Packet layout: | conv (4B) | OOB payload |
	return int(s.kcp.mtu) - convSize
}

// SendOOB sends an out-of-band (OOB) data packet.
//
// OOB packets:
//   - Are unreliable: they are NOT retransmitted if lost.
//   - Are unordered: delivery order is not guaranteed.
//   - Are unacknowledged: no ACKs are generated.
//   - Bypass the KCP reliable data path.
//   - Reuse the FEC header layout for demultiplexing, but are NOT protected by FEC.
//
// The OOB payload MUST fit into a single packet.
// If the payload is too large, an error is returned.
//
// If the internal send queue is full, the OOB packet is dropped silently.
func (s *UDPSession) SendOOB(data []byte) error {
	if s.fecEncoder == nil {
		return errors.New("OOB requires FEC to be enabled")
	}

	// lock the session during OOB packet construction
	s.mu.Lock()
	defer s.mu.Unlock()

	// Packet layout: | conv (4B) | OOB payload |
	size := convSize + len(data)
	if size > int(s.kcp.mtu) {
		return errors.New("OOB payload too large")
	}

	// Allocate buffer with reserved header space.
	// s.headerSize includes the space needed by the FEC encoder.
	buf := defaultBufferPool.Get()[:size+s.headerSize]
	// Encode conversation ID.
	binary.LittleEndian.PutUint32(buf[s.headerSize:], s.kcp.conv)

	// Copy OOB payload immediately after the conversation ID.
	copy(buf[s.headerSize+convSize:], data)

	// Enqueue the packet for post-processing.
	// Performs OOB framing, encryption, and transmission, bypassing FEC and KCP.
	return errors.WithStack(s.enqueuePostProcessing(sendRequest{buffer: buf, oob: true}))
}

// Both callers hold s.mu, so delivery must never block. KCP can retransmit
// dropped data and OOB delivery remains best effort.
func (s *UDPSession) enqueuePostProcessing(req sendRequest) error {
	// Close shuts the queue under the same lock, after the final flush.
	if s.isClosed() {
		defaultBufferPool.Put(req.buffer)
		return io.ErrClosedPipe
	}
	// Decide under the session lock. The encoder runs on another goroutine.
	if e, a := s.fecEncoder, s.adaptive; e != nil && a != nil && !req.oob {
		req.interleave = a.pacer != nil && a.maxWindow != 0 && !s.ackNoDelay && !a.singleGroup() &&
			s.kcp.interval <= IKCP_INTERVAL && s.kcp.rx_srtt > 8 && s.kcp.snd_buf.Len() >= 2*e.dataShards
		// After a short write, require a dense batch before pairing.
		// A few adjacent retries alone can keep two slow groups
		// waiting for each other across many subsequent writes.
		req.preferPair = a.preferPair(s.kcp) && (a.tailTicks == 0 || s.kcp.snd_buf.Len() >= 8*e.dataShards)
	}
	select {
	case s.chPostProcessing <- req:
		if e := s.fecEncoder; e != nil && !req.oob {
			s.fecSlot++
			if s.fecSlot == e.dataShards {
				s.fecSlot = 0
			}
		}
		return nil
	default:
		if s.adaptive != nil {
			s.adaptive.queueDrop = true
		}
		atomic.AddUint64(&DefaultSnmp.PostQueueDrops, 1)
		defaultBufferPool.Put(req.buffer)
		return nil
	}
}

func (s *UDPSession) notifyReadEvent() {
	select {
	case s.chReadEvent <- struct{}{}:
	default:
	}
}

func (s *UDPSession) notifyWriteEvent() {
	select {
	case s.chWriteEvent <- struct{}{}:
	default:
	}
}

func (s *UDPSession) notifyReadError(err error) {
	s.socketReadErrorOnce.Do(func() {
		s.socketReadError.Store(err)
		close(s.chSocketReadError)
	})
}

func (s *UDPSession) notifyWriteError(err error) {
	s.socketWriteErrorOnce.Do(func() {
		s.socketWriteError.Store(err)
		close(s.chSocketWriteError)
	})
}

// packet input pipeline:
// network -> [decryption ->] [crc32 ->] [FEC ->] [KCP input ->] stream -> application
func (s *UDPSession) packetInput(data []byte) {
	wireSize := len(data)
	switch block := s.block.(type) {
	case nil:
	case *aeadCrypt:
		nonceSize := block.NonceSize()
		if len(data) < nonceSize+block.Overhead() {
			return
		}

		nonce := data[:nonceSize]
		ciphertext := data[nonceSize:]

		plaintext, err := block.Open(ciphertext[:0], nonce, ciphertext, nil)
		if err != nil {
			atomic.AddUint64(&DefaultSnmp.InCsumErrors, 1)
			return
		}

		data = plaintext
	default:
		// decryption and crc32 check
		if len(data) < cryptHeaderSize {
			return
		}

		block.Decrypt(data, data)
		data = data[nonceSize:]

		checksum := crc32.ChecksumIEEE(data[crcSize:])
		if checksum != binary.LittleEndian.Uint32(data) {
			atomic.AddUint64(&DefaultSnmp.InCsumErrors, 1)
			return
		}

		data = data[crcSize:]
	}

	// basic check for minimum packet size
	// NOTE: OOB allows sending small packets and even empty packets.
	if len(data) < min(IKCP_OVERHEAD, fecHeaderSizePlus2+convSize) {
		atomic.AddUint64(&DefaultSnmp.KCPInErrors, 1)
		return
	}

	s.inputDatagram(data, wireSize)
}

// Count accepted datagrams at the same boundary as tx, including the
// nonce, checksum or AEAD tag stripped by the session or listener.
func (s *UDPSession) inputDatagram(data []byte, wireSize int) {
	atomic.AddUint64(&DefaultSnmp.InPkts, 1)
	atomic.AddUint64(&DefaultSnmp.InBytes, uint64(wireSize))
	s.kcpInput(data)
}

// kcpInput inputs a decrypted and crc32-checked packet into kcp with FEC handling
func (s *UDPSession) kcpInput(data []byte) {
	// 16bit kcp cmd [81-84] and frg [0-255] will not overlap with FEC type 0x00f1 0x00f2
	fecFlag := binary.LittleEndian.Uint16(data[4:])

	switch fecFlag {
	case typeData, typeParity: // packet with FEC
		if len(data) < fecHeaderSizePlus2 {
			atomic.AddUint64(&DefaultSnmp.InErrs, 1)
			return
		}

		var kcpInErrors uint64
		f := fecPacket(data)

		// lock
		s.mu.Lock()
		defer s.mu.Unlock()

		// if fecDecoder is not initialized, create one with default parameter
		// lazy initialization
		if s.fecDecoder == nil {
			s.fecDecoder = newFECDecoder(1, 1)
		}

		k := s.kcp
		previousUNA := k.snd_una
		// KCP input for data packets
		// only data packets are fed into kcp directly
		// parity packets are only used for recovery
		if f.flag() == typeData {
			// Respect manual pacing, windows and immediate ACKs. Bound the
			// wait by a small fraction of a window even with large FEC groups.
			s.kcp.fecAckLimit = 0
			if a := s.adaptive; a != nil && a.pacer != nil && a.maxWindow > 0 &&
				!s.ackNoDelay && !s.fecDecoder.shouldTune && s.kcp.interval <= IKCP_INTERVAL {
				s.kcp.fecPairLoss = s.fecDecoder.parityShards >= 2
				s.kcp.fecAckLimit, s.kcp.fecGap = s.fecDecoder.ackGaps(f.seqid(), s.kcp.rcv_wnd)
			}
			pending := k.repairPending
			if ret := s.kcp.Input(data[fecHeaderSizePlus2:], IKCP_PACKET_REGULAR, s.ackNoDelay); ret != 0 {
				kcpInErrors++
			}
			if !pending && k.repairPending {
				s.fecDecoder.gapGroup = f.seqid() / uint32(s.fecDecoder.shardSize)
			}
		}

		// FEC decoding
		// If there're some packets recovered from FEC, feed them into kcp
		recovers := s.fecDecoder.decode(f)
		for _, r := range recovers {
			if len(r) >= 2 { // must be larger than 2bytes
				sz := binary.LittleEndian.Uint16(r)
				if int(sz) <= len(r) && sz >= 2 {
					if ret := s.kcp.Input(r[2:sz], IKCP_PACKET_FEC, s.ackNoDelay); ret != 0 {
						kcpInErrors++
					}
				}
			}
			// recycle the buffer
			defaultBufferPool.Put(r)
		}

		// A spaced flow normally waits longer for parity. If the group
		// is already short even counting every remaining shard, release
		// selective ACKs after the ordinary reordering grace. A later
		// shard can still repair the gap before the retry arrives.
		if k.repairPending && len(k.acklist) > 0 && !k.interleavedFEC() &&
			k.timeouts.pacing.spacedFEC(k) && s.fecDecoder.shortOfShards(f.seqid()) &&
			repairGrace(currentMs(), k.repairStart) == 0 {
			k.repairPending = false
			k.flush(IKCP_FLUSH_FULL)
		}

		s.probeAfterACK(previousUNA)

		// to notify the readers to receive the data if there's any
		if n := s.kcp.PeekSize(); n > 0 {
			s.notifyReadEvent()
		}

		// to notify the writers if the window size allows to send more packets
		// and the remote window size is not full.
		waitsnd := s.kcp.WaitSnd()
		if waitsnd < int(s.kcp.snd_wnd) {
			s.notifyWriteEvent()
		}

		if kcpInErrors > 0 {
			atomic.AddUint64(&DefaultSnmp.KCPInErrors, kcpInErrors)
		}
	case typeOOB:
		// Count received OOB packet
		atomic.AddUint64(&DefaultSnmp.OOBPackets, 1)
		// If an OOB callback is registered, invoke it synchronously.
		// The callback is responsible for ensuring non-blocking behavior.
		if callback := s.callbackForOOB.Load(); callback != nil {
			// Data layout: | FEC header (fecHeaderSizePlus2) | conv (4B) | OOB payload |
			callback.(OOBCallBackType)(data[fecHeaderSizePlus2+convSize:])
		}
	default: // packet without FEC
		s.mu.Lock()
		defer s.mu.Unlock()

		s.kcp.fecAckLimit = 0
		previousUNA := s.kcp.snd_una
		if ret := s.kcp.Input(data, IKCP_PACKET_REGULAR, s.ackNoDelay); ret != 0 {
			atomic.AddUint64(&DefaultSnmp.KCPInErrors, 1)
		}
		s.probeAfterACK(previousUNA)

		if n := s.kcp.PeekSize(); n > 0 {
			s.notifyReadEvent()
		}

		waitsnd := s.kcp.WaitSnd()
		if waitsnd < int(s.kcp.snd_wnd) {
			s.notifyWriteEvent()
		}
		return
	}
}

// A whole window can arrive between ticks, even on a path without FEC.
// Probe before waking the writer, with the same loss and credit checks
// as update. Manual windows and manual rates never enter this path.
func (s *UDPSession) probeAfterACK(previousUNA uint32) {
	k := s.kcp
	if a := k.timeouts.pacing; a != nil && k.snd_una != previousUNA &&
		(a.probeLimit > 0 || a.uncappedFEC(k) || a.uncappedPlain(k)) &&
		!a.hadLoss && a.speed == a.baseRate && k.minRTT > 8 &&
		(k.snd_una-a.una >= k.snd_wnd || a.startupProbe(k, k.snd_una-a.una)) &&
		(k.snd_wnd < a.maxWindow || k.snd_wnd < a.longLimit(k)) {
		s.adjustSend(time.Now())
	}
}

type (
	// Listener defines a server which will be waiting to accept incoming connections
	Listener struct {
		block        BlockCrypt     // block encryption
		dataShards   int            // FEC data shard
		parityShards int            // FEC parity shard
		conn         net.PacketConn // the underlying packet connection
		ownConn      bool           // true if we created conn internally, false if provided by caller

		pacing      PacingGroup
		sessions    map[string]*UDPSession // pending and accepted sessions
		sessionLock sync.RWMutex           // also guards publication against Close
		controlLock sync.Mutex             // never hold sessionLock across caller code
		chAccepts   chan *UDPSession       // Listen() backlog
		die         chan struct{}          // notify the listener has closed

		// socket error handling
		socketReadError     atomic.Value
		chSocketReadError   chan struct{}
		socketReadErrorOnce sync.Once

		rd ioDeadline // read deadline for Accept()
	}
)

// packet input stage
func (l *Listener) packetInput(data []byte, addr net.Addr) {
	wireSize := len(data)
	switch block := l.block.(type) {
	case nil:
	case *aeadCrypt:
		nonceSize := block.NonceSize()
		if len(data) < nonceSize+block.Overhead() {
			return
		}

		nonce := data[:nonceSize]
		ciphertext := data[nonceSize:]

		plaintext, err := block.Open(ciphertext[:0], nonce, ciphertext, nil)
		if err != nil {
			atomic.AddUint64(&DefaultSnmp.InCsumErrors, 1)
			return
		}

		data = plaintext
	default:
		// decryption and crc32 check
		if len(data) < cryptHeaderSize {
			return
		}

		block.Decrypt(data, data)
		data = data[nonceSize:]

		checksum := crc32.ChecksumIEEE(data[crcSize:])
		if checksum != binary.LittleEndian.Uint32(data) {
			atomic.AddUint64(&DefaultSnmp.InCsumErrors, 1)
			return
		}

		data = data[crcSize:]
	}

	// basic check for minimum packet size
	// NOTE: OOB allows sending small packets and even empty packets.
	if len(data) < min(IKCP_OVERHEAD, fecHeaderSizePlus2+convSize) {
		return
	}

	// look for existing session
	key := addr.String()
	l.sessionLock.RLock()
	s, exist := l.sessions[key]
	closed := l.isClosed()
	l.sessionLock.RUnlock()

	var conv, sn uint32
	hasConv := false

	// try to get conversation id from the packet
	// 16bit kcp cmd [81-84] and frg [0-255] will not overlap with FEC type 0x00f1 0x00f2
	fecFlag := binary.LittleEndian.Uint16(data[4:])

	switch fecFlag {
	case typeData:
		// data packet of FEC, conversation id inside
		if len(data) < fecHeaderSizePlus2+IKCP_OVERHEAD {
			break
		}

		hasConv = true
		conv = binary.LittleEndian.Uint32(data[fecHeaderSizePlus2:])
		sn = binary.LittleEndian.Uint32(data[fecHeaderSizePlus2+IKCP_SN_OFFSET:])
	case typeParity:
		// parity packet of FEC, conversation id inside
	case typeOOB:
		// OOB packets always carry the conversation ID immediately after the FEC header.
		hasConv = true
		// Data layout: | FEC header (fecHeaderSizePlus2) | conv (4B) | OOB payload |
		conv = binary.LittleEndian.Uint32(data[fecHeaderSizePlus2:])
	default:
		// packet without FEC
		if len(data) < IKCP_OVERHEAD { // basic check for minimum kcp packet size
			return
		}
		hasConv = true
		conv = binary.LittleEndian.Uint32(data)
		sn = binary.LittleEndian.Uint32(data[IKCP_SN_OFFSET:])
	}

	// on an existing connection
	if exist {
		// If we have a valid conversation id or we cannot get conversation id from the packet,
		// just feed the data into the existing session.
		if !hasConv || conv == s.kcp.conv {
			s.inputDatagram(data, wireSize)
			return
		}
		// conversation id mismatched, only accept reset packet with sn == 0
		if sn != 0 || closed {
			return
		}
		// Close will remove the session from listener's session map,
		// So we can create a new session with the same addr below.
		s.Close()
	}

	// The connection does not exist, try to create a new one.
	// But if we don't have a valid conversation id, nothing we can do here except dropping the packet.
	if !hasConv || closed {
		return
	}

	// Now we have a valid conversation id here without a session object, create a new session.
	// do not let the new sessions overwhelm accept queue
	if len(l.chAccepts) >= cap(l.chAccepts) {
		atomic.AddUint64(&DefaultSnmp.AcceptQueueDrops, 1)
		return
	}

	// new session
	s = newUDPSession(conv, l.dataShards, l.parityShards, l, l.conn, false, addr, l.block)
	s.inputDatagram(data, wireSize)
	l.sessionLock.Lock()
	if l.isClosed() {
		l.sessionLock.Unlock()
		s.discardPending()
		return
	}
	// The monitor is the only producer. Publish under the same lock as
	// Close, so a session cannot be queued after the backlog was drained.
	l.sessions[key] = s
	l.chAccepts <- s
	l.sessionLock.Unlock()
}

func (l *Listener) notifyReadError(err error) {
	l.socketReadErrorOnce.Do(func() {
		l.socketReadError.Store(err)
		close(l.chSocketReadError)

		// propagate read error to all sessions
		l.sessionLock.RLock()
		for _, s := range l.sessions {
			s.notifyReadError(err)
		}
		l.sessionLock.RUnlock()
	})
}

// SetReadBuffer sets the socket read buffer for the Listener
func (l *Listener) SetReadBuffer(bytes int) error {
	if conn, ok := l.conn.(setReadBuffer); ok {
		return conn.SetReadBuffer(bytes)
	}
	return errInvalidOperation
}

// SetWriteBuffer sets the socket write buffer for the Listener
func (l *Listener) SetWriteBuffer(bytes int) error {
	if conn, ok := l.conn.(setWriteBuffer); ok {
		return conn.SetWriteBuffer(bytes)
	}
	return errInvalidOperation
}

// SetDSCP sets the six DSCP bits of IPv4 TOS or IPv6 Traffic Class.
//
// if the underlying connection has implemented `func SetDSCP(int) error`, SetDSCP() will invoke
// this function instead.
func (l *Listener) SetDSCP(dscp int) error {
	// interface enabled
	if conn, ok := l.conn.(setDSCP); ok {
		return conn.SetDSCP(dscp)
	}

	conn, ok := l.conn.(net.Conn)
	if !ok {
		return errInvalidOperation
	}

	var succeed bool
	if err := ipv4.NewConn(conn).SetTOS(dscp << 2); err == nil {
		succeed = true
	}

	if err := ipv6.NewConn(conn).SetTrafficClass(dscp << 2); err == nil {
		succeed = true
	}

	if succeed {
		return nil
	}

	return errInvalidOperation
}

// Accept implements the Accept method in the Listener interface; it waits for the next call and returns a generic Conn.
func (l *Listener) Accept() (net.Conn, error) {
	return l.AcceptKCP()
}

// AcceptKCP accepts a KCP connection
func (l *Listener) AcceptKCP() (*UDPSession, error) {
	for {
		select {
		case <-l.rd.wait():
			return nil, errors.WithStack(errTimeout)
		case c := <-l.chAccepts:
			// A concurrent Close may have won while we were receiving.
			// Once dequeued, only this caller owns the pending session.
			if l.isClosed() {
				c.discardPending()
				return nil, errors.WithStack(io.ErrClosedPipe)
			}
			if !c.isClosed() { // a newer conversation can replace a queued one
				return c, nil
			}
		case <-l.chSocketReadError:
			return nil, l.socketReadError.Load().(error)
		case <-l.die:
			return nil, errors.WithStack(io.ErrClosedPipe)
		}
	}
}

// SetDeadline sets the deadline associated with the listener. A zero time value disables the deadline.
func (l *Listener) SetDeadline(t time.Time) error {
	l.SetReadDeadline(t)
	l.SetWriteDeadline(t)
	return nil
}

// SetReadDeadline implements the Conn SetReadDeadline method.
func (l *Listener) SetReadDeadline(t time.Time) error {
	l.rd.set(t)
	return nil
}

// SetWriteDeadline implements the Conn SetWriteDeadline method.
func (l *Listener) SetWriteDeadline(t time.Time) error {
	return errInvalidOperation
}

func (l *Listener) isClosed() bool {
	select {
	case <-l.die:
		return true
	default:
		return false
	}
}

// Sessions not yet handed to AcceptKCP have no owner to close them.
// Do not flush their queued packets to a socket that is being released.
func (s *UDPSession) discardPending() {
	s.stopTx.Store(true)
	s.Close()
}

// Close stops accepting new sessions and releases the unclaimed backlog.
// Callers retain ownership of previously accepted sessions and borrowed sockets.
func (l *Listener) Close() error {
	l.sessionLock.Lock()
	if l.isClosed() {
		l.sessionLock.Unlock()
		return errors.WithStack(io.ErrClosedPipe)
	}
	close(l.die)
	l.sessionLock.Unlock()
	l.rd.set(time.Time{})

	// Session.Close removes itself from the map and takes sessionLock.
	// No new sessions can be published now. Race only with other receivers.
	for {
		select {
		case s := <-l.chAccepts:
			s.discardPending()
		default:
			if l.ownConn {
				return l.conn.Close()
			}
			return nil
		}
	}
}

// Control applys a procedure to the underly socket fd.
// CAUTION: BE VERY CAREFUL TO USE THIS FUNCTION, YOU MAY BREAK THE PROTOCOL.
func (l *Listener) Control(f func(conn net.PacketConn) error) error {
	l.controlLock.Lock()
	defer l.controlLock.Unlock()

	return f(l.conn)
}

// Do not remove a replacement conversation when an older session closes.
func (l *Listener) closeSession(s *UDPSession) {
	key := s.remote.String()
	l.sessionLock.Lock()
	defer l.sessionLock.Unlock()

	if l.sessions[key] == s {
		delete(l.sessions, key)
	}
}

// Addr returns the listener's network address, The Addr returned is shared by all invocations of Addr, so do not modify it.
func (l *Listener) Addr() net.Addr {
	return l.conn.LocalAddr()
}

// Listen listens for incoming KCP packets addressed to the local address laddr on the network "udp",
func Listen(laddr string) (net.Listener, error) {
	return ListenWithOptions(laddr, nil, 0, 0)
}

// ListenWithOptions listens for incoming KCP packets addressed to the local address laddr on the network "udp" with packet encryption.
//
// 'block' is the block encryption algorithm to encrypt packets.
//
// 'dataShards', 'parityShards' specify how many parity packets will be generated following the data packets.
//
// Check https://github.com/klauspost/reedsolomon for details
func ListenWithOptions(laddr string, block BlockCrypt, dataShards, parityShards int) (*Listener, error) {
	udpaddr, err := net.ResolveUDPAddr("udp", laddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	conn, err := net.ListenUDP("udp", udpaddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return serveConn(block, dataShards, parityShards, conn, true)
}

// ServeConn serves KCP protocol for a single packet connection.
func ServeConn(block BlockCrypt, dataShards, parityShards int, conn net.PacketConn) (*Listener, error) {
	return serveConn(block, dataShards, parityShards, conn, false)
}

func serveConn(block BlockCrypt, dataShards, parityShards int, conn net.PacketConn, ownConn bool) (*Listener, error) {
	l := new(Listener)
	l.conn = conn
	l.ownConn = ownConn
	l.sessions = make(map[string]*UDPSession)
	l.chAccepts = make(chan *UDPSession, acceptBacklog)
	l.die = make(chan struct{})
	l.dataShards = dataShards
	l.parityShards = parityShards
	l.block = block
	l.chSocketReadError = make(chan struct{})
	go l.monitor()
	return l, nil
}

// Dial connects to the remote address "raddr" on the network "udp" without encryption and FEC
func Dial(raddr string) (net.Conn, error) {
	return DialWithOptions(raddr, nil, 0, 0)
}

// DialWithOptions connects to the remote address "raddr" on the network "udp" with packet encryption
//
// 'block' is the block encryption algorithm to encrypt packets.
//
// 'dataShards', 'parityShards' specify how many parity packets will be generated following the data packets.
//
// Check https://github.com/klauspost/reedsolomon for details
func DialWithOptions(raddr string, block BlockCrypt, dataShards, parityShards int) (*UDPSession, error) {
	// network type detection
	udpaddr, err := net.ResolveUDPAddr("udp", raddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	network := "udp4"
	if udpaddr.IP.To4() == nil {
		network = "udp"
	}

	var convid uint32
	if err := binary.Read(rand.Reader, binary.LittleEndian, &convid); err != nil {
		return nil, errors.Wrap(err, "generate KCP conversation ID")
	}
	conn, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return newUDPSession(convid, dataShards, parityShards, nil, conn, true, udpaddr, block), nil
}

// NewConn4 establishes a session and talks KCP protocol over a packet connection.
func NewConn4(convid uint32, raddr net.Addr, block BlockCrypt, dataShards, parityShards int, ownConn bool, conn net.PacketConn) (*UDPSession, error) {
	return newUDPSession(convid, dataShards, parityShards, nil, conn, ownConn, raddr, block), nil
}

// NewConn3 establishes a session and talks KCP protocol over a packet connection.
func NewConn3(convid uint32, raddr net.Addr, block BlockCrypt, dataShards, parityShards int, conn net.PacketConn) (*UDPSession, error) {
	return newUDPSession(convid, dataShards, parityShards, nil, conn, false, raddr, block), nil
}

// NewConn2 establishes a session and talks KCP protocol over a packet connection.
func NewConn2(raddr net.Addr, block BlockCrypt, dataShards, parityShards int, conn net.PacketConn) (*UDPSession, error) {
	var convid uint32
	if err := binary.Read(rand.Reader, binary.LittleEndian, &convid); err != nil {
		return nil, errors.Wrap(err, "generate KCP conversation ID")
	}
	return NewConn3(convid, raddr, block, dataShards, parityShards, conn)
}

// NewConn establishes a session and talks KCP protocol over a packet connection.
func NewConn(raddr string, block BlockCrypt, dataShards, parityShards int, conn net.PacketConn) (*UDPSession, error) {
	udpaddr, err := net.ResolveUDPAddr("udp", raddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return NewConn2(udpaddr, block, dataShards, parityShards, conn)
}

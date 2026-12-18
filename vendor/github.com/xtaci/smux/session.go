// MIT License
//
// Copyright (c) 2016-2017 xtaci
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

package smux

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultAcceptBacklog = 1024
	minShaperNotifySize  = 16
	maxShaperSize        = 1024
	openCloseTimeout     = 30 * time.Second // Timeout for opening/closing streams
)

// resultChanPool reduces allocation of result channels
var resultChanPool = sync.Pool{
	New: func() any {
		return make(chan writeResult, 1)
	},
}

// CLASSID represents the class of a frame
type CLASSID int

const (
	CLSCTRL CLASSID = iota // prioritized control signal
	CLSDATA
)

// timeoutError representing timeouts for operations such as accept, read and write
//
// To better cooperate with the standard library, timeoutError should implement the standard library's `net.Error`.
//
// For example, using smux to implement net.Listener and work with http.Server, the keep-alive connection (*smux.Stream) will be unexpectedly closed.
// For more details, see https://github.com/xtaci/smux/pull/99.
type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Temporary() bool { return true }
func (timeoutError) Timeout() bool   { return true }

var (
	ErrOpenCanceled              = errors.New("stream open canceled")
	ErrInvalidProtocol           = errors.New("invalid protocol")
	ErrConsumed                  = errors.New("peer consumed more than sent")
	ErrGoAway                    = errors.New("stream id overflows, should start a new connection")
	ErrTimeout         net.Error = &timeoutError{}
	ErrWouldBlock                = errors.New("operation would block on IO")
)

// writeRequest represents a request to write a frame
type writeRequest struct {
	class  CLASSID
	frame  Frame
	seq    uint32
	result chan writeResult
	state  *atomic.Uint32 // 0 queued, 1 sending, 2 canceled
}

// writeResult represents the result of a write request
type writeResult struct {
	n   int
	err error
}

// Session defines a multiplexed connection for streams
type Session struct {
	conn io.ReadWriteCloser

	peerWindowSupport uint32 // v1 window offer received before peer data

	config           *Config
	goAway           int32  // flag id exhausted
	nextStreamID     uint32 // next stream identifier
	nextStreamIDLock sync.Mutex

	bucket       int32         // token bucket
	bucketNotify chan struct{} // used for waiting for tokens

	streams    map[uint32]*stream // all streams in this session
	streamLock sync.Mutex         // locks streams

	die     chan struct{} // flag session has died
	dieOnce sync.Once
	closed  int32 // atomic flag for fast IsClosed check

	// socket error handling
	socketReadError      atomic.Value
	socketWriteError     atomic.Value
	chSocketReadError    chan struct{}
	chSocketWriteError   chan struct{}
	socketReadErrorOnce  sync.Once
	socketWriteErrorOnce sync.Once

	// smux protocol errors
	protoError     atomic.Value
	chProtoError   chan struct{}
	protoErrorOnce sync.Once

	chAccepts chan *stream

	sessionIsActive int32        // flag session is active
	acceptDeadline  atomic.Value // deadline for Accept()

	requestID        uint32            // Monotonic increasing write request ID
	shaper           chan writeRequest // a shaper for writing
	sq               *shaperQueue
	chShaperPending  chan struct{}
	chShaperConsumed chan struct{}
}

func newSession(config *Config, conn io.ReadWriteCloser, client bool) *Session {
	s := new(Session)
	s.die = make(chan struct{})
	s.conn = conn
	s.config = config
	s.streams = make(map[uint32]*stream)
	s.chAccepts = make(chan *stream, defaultAcceptBacklog)
	s.bucket = int32(config.MaxReceiveBuffer)
	s.bucketNotify = make(chan struct{}, 1)
	s.shaper = make(chan writeRequest, maxShaperSize)
	s.chSocketReadError = make(chan struct{})
	s.chSocketWriteError = make(chan struct{})
	s.chProtoError = make(chan struct{})
	s.chShaperPending = make(chan struct{}, 1)
	s.chShaperConsumed = make(chan struct{}, 1)
	s.sq = NewShaperQueue()

	if client {
		s.nextStreamID = 1
	} else {
		s.nextStreamID = 0
	}

	go s.shaperLoop()
	go s.recvLoop()
	go s.sendLoop()
	if !config.KeepAliveDisabled {
		go s.keepalive()
	}
	return s
}

// OpenStream is used to create a new stream
func (s *Session) OpenStream() (*Stream, error) {
	return s.OpenStreamWithCheck(nil)
}

// OpenStreamWithCheck allows an already abandoned local socket to cancel
// its pending SYN. The check never runs for opens faster than 100 ms.
func (s *Session) OpenStreamWithCheck(abandoned func() bool) (*Stream, error) {
	if s.IsClosed() {
		return nil, io.ErrClosedPipe
	}

	// generate stream id
	s.nextStreamIDLock.Lock()
	if s.goAway > 0 {
		s.nextStreamIDLock.Unlock()
		return nil, ErrGoAway
	}

	// check for stream id overflow
	if s.nextStreamID+2 < s.nextStreamID {
		s.goAway = 1
		s.nextStreamIDLock.Unlock()
		return nil, ErrGoAway
	}

	// allocate next stream id
	s.nextStreamID += 2
	sid := s.nextStreamID
	s.nextStreamIDLock.Unlock()

	stream := newStream(sid, s.config.MaxFrameSize, s)
	// Register before sending SYN: a peer can reply before the SYN write returns.
	s.streamLock.Lock()
	select {
	case <-s.chSocketReadError:
		s.streamLock.Unlock()
		return nil, s.socketReadError.Load().(error)
	case <-s.chSocketWriteError:
		s.streamLock.Unlock()
		return nil, s.socketWriteError.Load().(error)
	case <-s.die:
		s.streamLock.Unlock()
		return nil, io.ErrClosedPipe
	default:
		s.streams[sid] = stream
	}
	s.streamLock.Unlock()
	if err := s.writeSYN(sid, abandoned); err != nil {
		stream.sessionClose()
		s.streamClosed(sid)
		return nil, err
	}
	select {
	case <-s.chSocketReadError:
		s.streamClosed(sid)
		return nil, s.socketReadError.Load().(error)
	case <-s.chSocketWriteError:
		s.streamClosed(sid)
		return nil, s.socketWriteError.Load().(error)
	case <-s.die:
		s.streamClosed(sid)
		return nil, io.ErrClosedPipe
	default:
		return &Stream{&streamHandle{stream}}, nil
	}
}

// Open returns a generic ReadWriteCloser
func (s *Session) Open() (io.ReadWriteCloser, error) {
	return s.OpenStream()
}

// AcceptStream is used to block until the next available stream
// is ready to be accepted.
func (s *Session) AcceptStream() (*Stream, error) {
	var deadline <-chan time.Time
	if d, ok := s.acceptDeadline.Load().(time.Time); ok && !d.IsZero() {
		timer := time.NewTimer(time.Until(d))
		defer timer.Stop()
		deadline = timer.C
	}

	select {
	case stream := <-s.chAccepts:
		handle := &streamHandle{stream}
		runtime.SetFinalizer(handle, func(s *streamHandle) {
			s.Close()
		})
		return &Stream{handle}, nil
	case <-deadline:
		return nil, ErrTimeout
	case <-s.chSocketReadError:
		return nil, s.socketReadError.Load().(error)
	case <-s.chProtoError:
		return nil, s.protoError.Load().(error)
	case <-s.die:
		return nil, io.ErrClosedPipe
	}
}

// Accept Returns a generic ReadWriteCloser instead of smux.Stream
func (s *Session) Accept() (io.ReadWriteCloser, error) {
	return s.AcceptStream()
}

// Close is used to close the session and all streams.
func (s *Session) Close() error {
	var once bool
	s.dieOnce.Do(func() {
		atomic.StoreInt32(&s.closed, 1)
		close(s.die)
		once = true
	})

	if !once {
		return io.ErrClosedPipe
	}

	s.streamLock.Lock()
	for k := range s.streams {
		s.streams[k].sessionClose()
	}
	s.streamLock.Unlock()
	return s.conn.Close()
}

// CloseChan can be used by someone who wants to be notified immediately when this
// session is closed
func (s *Session) CloseChan() <-chan struct{} {
	return s.die
}

// notifyBucket notifies recvLoop that bucket is available
func (s *Session) notifyBucket() {
	select {
	case s.bucketNotify <- struct{}{}:
	default:
	}
}

func (s *Session) notifyReadError(err error) {
	s.socketReadErrorOnce.Do(func() {
		s.socketReadError.Store(err)
		close(s.chSocketReadError)
	})
	s.Close()
}

func (s *Session) notifyWriteError(err error) {
	s.socketWriteErrorOnce.Do(func() {
		s.socketWriteError.Store(err)
		close(s.chSocketWriteError)
	})
	s.Close()
}

func (s *Session) notifyProtoError(err error) {
	s.protoErrorOnce.Do(func() {
		s.protoError.Store(err)
		close(s.chProtoError)
	})
	s.Close()
}

// IsClosed does a safe check to see if we have shutdown
func (s *Session) IsClosed() bool {
	return atomic.LoadInt32(&s.closed) != 0
}

// PendingOutput lets a retired path drain its last data and FIN.
func (s *Session) PendingOutput() bool {
	t, ok := s.conn.(interface{ PendingOutput() bool })
	return ok && t.PendingOutput()
}

// Cold forwards the optional transport reuse hint.
func (s *Session) Cold() bool {
	t, ok := s.conn.(interface{ Cold() bool })
	return ok && t.Cold()
}

// PeerMissing checks whether the remote conversation still exists.
func (s *Session) PeerMissing(ctx context.Context, budget time.Duration) bool {
	t, ok := s.conn.(interface {
		PeerMissing(context.Context, time.Duration) bool
	})
	return ok && t.PeerMissing(ctx, budget)
}

// Stalled allows a dialer to place new streams on a fresh transport
// without aborting existing streams or guessing from application silence.
func (s *Session) Stalled() bool {
	c, ok := s.conn.(interface{ Stalled() bool })
	return ok && c.Stalled()
}

// IdleForProbe permits a longer continuity check when the last local
// writer is finished. A half-closed stream can still receive data and
// must continue to count towards NumStreams for draining and shutdown.
func (s *Session) IdleForProbe() bool {
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	if len(s.streams) > 1 {
		return false
	}
	for _, stream := range s.streams {
		select {
		case <-stream.chWriteClosed:
		default:
			return false
		}
	}
	return true
}

// NumStreams returns the number of currently open streams
func (s *Session) NumStreams() int {
	if s.IsClosed() {
		return 0
	}
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	return len(s.streams)
}

// SetDeadline sets a deadline used by Accept* calls.
// A zero time value disables the deadline.
func (s *Session) SetDeadline(t time.Time) error {
	s.acceptDeadline.Store(t)
	return nil
}

// LocalAddr satisfies net.Conn interface
func (s *Session) LocalAddr() net.Addr {
	if ts, ok := s.conn.(interface {
		LocalAddr() net.Addr
	}); ok {
		return ts.LocalAddr()
	}
	return nil
}

// RemoteAddr satisfies net.Conn interface
func (s *Session) RemoteAddr() net.Addr {
	if ts, ok := s.conn.(interface {
		RemoteAddr() net.Addr
	}); ok {
		return ts.RemoteAddr()
	}
	return nil
}

// notify the session that a stream has closed
func (s *Session) streamClosed(sid uint32) {
	s.streamLock.Lock()
	defer s.streamLock.Unlock()

	stream, ok := s.streams[sid]
	if !ok {
		return
	}

	if n := stream.recycleTokens(); n > 0 {
		// return remaining tokens to the bucket
		if atomic.AddInt32(&s.bucket, int32(n)) > 0 {
			s.notifyBucket()
		}
	}
	delete(s.streams, sid)
}

// returnTokens is called by stream to return token after read
func (s *Session) returnTokens(n int) {
	if atomic.AddInt32(&s.bucket, int32(n)) > 0 {
		s.notifyBucket()
	}
}

// The offer is an ordinary payload-free NOP with a reserved stream ID.
// Only exchange UPD frames on v1 after the peer has advertised support.
const v1WindowOffer uint32 = 0x4b435731 // KCW1

func (s *Session) offerWindow() bool {
	return s.config.Version == 1 && s.config.OfferV1Window
}

func (s *Session) windowUpdates() bool {
	return s.config.Version == 2 || (s.offerWindow() && atomic.LoadUint32(&s.peerWindowSupport) != 0)
}

// recvLoop keeps on reading from underlying connection if tokens are available
func (s *Session) recvLoop() {
	var hdr rawHeader
	var updHdr updHeader
	first := true

	for {
		// Wait until we have tokens or session is closed.
		for atomic.LoadInt32(&s.bucket) <= 0 && !s.IsClosed() {
			select {
			case <-s.bucketNotify:
			case <-s.die:
				// If it returns here, Accept() and OpenStream() are unblocked with io.ErrClosedPipe,
				// causing recvLoop to exit gracefully. If recvLoop is blocked in io.ReadFull, however,
				// it will be unblocked by a socket read error instead.
				return
			}
		}

		// As long as we have tokens, try to read frames.
		// read header first
		_, err := io.ReadFull(s.conn, hdr[:])
		if err != nil {
			s.notifyReadError(err)
			return
		}

		// Mark the session as active
		atomic.StoreInt32(&s.sessionIsActive, 1)

		// validate protocol version
		if hdr.Version() != byte(s.config.Version) {
			s.notifyProtoError(ErrInvalidProtocol)
			return
		}

		// handle different command types
		sid := hdr.StreamID()
		if first {
			first = false
			if s.offerWindow() && hdr.Cmd() == cmdNOP && sid == v1WindowOffer && hdr.Length() == 0 {
				atomic.StoreUint32(&s.peerWindowSupport, 1)
			}
		}
		switch hdr.Cmd() {
		case cmdNOP:
		case cmdSYN: // stream opening
			var accepted *stream
			s.streamLock.Lock()
			if _, ok := s.streams[sid]; !ok {
				stream := newStream(sid, s.config.MaxFrameSize, s)
				s.streams[sid] = stream
				accepted = stream
			}
			s.streamLock.Unlock()

			if accepted != nil {
				select {
				case s.chAccepts <- accepted:
				case <-s.die:
				}
			}

		case cmdFIN: // stream closing
			s.streamLock.Lock()
			st := s.streams[sid]
			s.streamLock.Unlock()
			if st != nil {
				st.fin() // fin unblocks the readers and writers
			}

		case cmdPSH: // data frame
			if hdr.Length() == 0 {
				continue
			}

			// read payload from the underlying connection
			pNewbuf := defaultAllocator.Get(int(hdr.Length()))
			written, err := io.ReadFull(s.conn, *pNewbuf)
			if err != nil {
				s.notifyReadError(err)

				// recycle the buffer immediately.
				defaultAllocator.Put(pNewbuf)
				return
			}

			// push data to the corresponding stream
			s.streamLock.Lock()
			if stream, ok := s.streams[sid]; ok {
				stream.pushBytes(pNewbuf)
				// deduct tokens from the bucket
				atomic.AddInt32(&s.bucket, -int32(written))
				stream.wakeupReader()
			} else {
				// data directed to a missing/closed stream, recycle the buffer immediately.
				defaultAllocator.Put(pNewbuf)
			}
			s.streamLock.Unlock()

		case cmdUPD: // v2 or consensual v1 flow control
			if !s.windowUpdates() || int(hdr.Length()) != len(updHdr) {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}

			_, err := io.ReadFull(s.conn, updHdr[:])
			if err != nil {
				s.notifyReadError(err)
				return
			}

			// update the window size for the corresponding stream
			s.streamLock.Lock()
			st := s.streams[sid]
			s.streamLock.Unlock()
			if st != nil {
				st.update(updHdr.Consumed(), updHdr.Window())
			}

		default:
			s.notifyProtoError(ErrInvalidProtocol)
			return
		}
	}
}

func (s *Session) transportTimedOut() bool {
	c, ok := s.conn.(interface{ StalledFor(time.Duration) bool })
	return ok && c.StalledFor(s.config.KeepAliveTimeout)
}

// keepalive sends NOP frames periodically to keep the connection alive
func (s *Session) keepalive() {
	tickerPing := time.NewTicker(s.config.KeepAliveInterval)
	tickerTimeout := time.NewTicker(s.config.KeepAliveTimeout)
	defer tickerPing.Stop()
	defer tickerTimeout.Stop()
	for {
		select {
		case <-tickerPing.C:
			s.writeFrameInternal(newFrame(byte(s.config.Version), cmdNOP, 0), tickerPing.C, CLSCTRL)
			s.notifyBucket() // force a wakeup signal to the recvLoop
		case <-tickerTimeout.C:
			if !atomic.CompareAndSwapInt32(&s.sessionIsActive, 1, 0) {
				// A full bucket can hide a dead peer. A healthy slow reader
				// still acknowledges KCP heartbeats. Preserve flow control
				// unless the transport independently confirms a full timeout.
				if atomic.LoadInt32(&s.bucket) > 0 || s.transportTimedOut() {
					s.Close()
					return
				}
			}
		case <-s.die:
			return
		}
	}
}

// shaperLoop implements a priority queue and bandwidth shaping for write requests.
// Eg: Control messages are prioritized over data messages, and shaper tries
// it's best to keep fair bandwidth among streams.
func (s *Session) shaperLoop() {
	chShaper := s.shaper

	for {
		select {
		case <-s.die:
			return
		case r := <-chShaper:
			s.sq.Push(r)
			// notify sendLoop there are pending requests
			if len(chShaper) == 0 || s.sq.Len() > minShaperNotifySize {
				s.notifyShaperPending()
			}

			if s.sq.Len() >= maxShaperSize {
				// stop accepting new requests temporarily if shaper queue is full
				chShaper = nil
			}
		case <-s.chShaperConsumed:
			// re-enable shaper channel
			chShaper = s.shaper
		}
	}
}

// notifyShaperPending notifies sendLoop that there are pending requests
func (s *Session) notifyShaperPending() {
	select {
	case s.chShaperPending <- struct{}{}:
	default:
	}
}

// notifyShaperConsumed notifies when shaper queue is being consumed
func (s *Session) notifyShaperConsumed() {
	select {
	case s.chShaperConsumed <- struct{}{}:
	default:
	}
}

// sendLoop sends frames over the underlying connection
func (s *Session) sendLoop() {
	var buf []byte
	var n int
	var err error
	var vec [][]byte // vector for writeBuffers

	bw, ok := s.conn.(interface {
		WriteBuffers(v [][]byte) (n int, err error)
	})

	// Piggyback the offer on the first real write. No extra round trip,
	// no traffic from an idle prewarmed session, no additional goroutine.
	prefix := 0
	if s.offerWindow() {
		prefix = headerSize
	}
	if ok {
		buf = make([]byte, prefix+headerSize)
		vec = make([][]byte, 2)
	} else {
		buf = make([]byte, prefix+(1<<16)+headerSize)
	}
	if prefix != 0 {
		buf[0], buf[1] = 1, cmdNOP
		binary.LittleEndian.PutUint32(buf[4:], v1WindowOffer)
	}

EVENT_LOOP:
	for {
		select {
		case <-s.die:
			return
		case <-s.chShaperPending:
			for {
				request, ok := s.sq.Pop()
				if !ok {
					// notify shaperLoop to accept new requests
					s.notifyShaperConsumed()
					goto EVENT_LOOP
				}
				if !request.state.CompareAndSwap(0, 1) {
					continue
				}

				header := buf[prefix:]
				header[0] = request.frame.ver
				header[1] = request.frame.cmd
				binary.LittleEndian.PutUint16(header[2:], uint16(len(request.frame.data)))
				binary.LittleEndian.PutUint32(header[4:], request.frame.sid)

				// support for scatter-gather I/O
				if len(vec) > 0 {
					vec[0] = buf[:prefix+headerSize]
					vec[1] = request.frame.data
					n, err = bw.WriteBuffers(vec)
				} else {
					copy(header[headerSize:], request.frame.data)
					n, err = s.conn.Write(buf[:prefix+headerSize+len(request.frame.data)])
				}

				n -= prefix + headerSize
				prefix = 0
				if n < 0 {
					n = 0
				}

				result := writeResult{
					n:   n,
					err: err,
				}

				request.result <- result

				// store conn error
				if err != nil {
					s.notifyWriteError(err)
					return
				}
			}
		}
	}
}

// Reuse the existing open timer. Poll only when a SYN is blocked and
// preserve the original absolute timeout for every live caller.
type openCheck struct {
	timer     *time.Timer
	until     time.Time
	abandoned func() bool
}

const openCheckInterval = 100 * time.Millisecond

func (w *openCheck) expired() error {
	if w == nil || !time.Now().Before(w.until) {
		return ErrTimeout
	}
	if w.abandoned() {
		return ErrOpenCanceled
	}
	d := time.Until(w.until)
	if d > openCheckInterval {
		d = openCheckInterval
	}
	w.timer.Reset(d)
	return nil
}

func (s *Session) writeSYN(sid uint32, abandoned func() bool) error {
	f := newFrame(byte(s.config.Version), cmdSYN, sid)
	if abandoned == nil {
		timer := time.NewTimer(openCloseTimeout)
		defer timer.Stop()
		_, err := s.writeFrameInternal(f, timer.C, CLSCTRL)
		return err
	}
	w := openCheck{time.NewTimer(openCheckInterval), time.Now().Add(openCloseTimeout), abandoned}
	defer w.timer.Stop()
	_, err, _ := s.writeFrameChecked(f, w.timer.C, CLSCTRL, &w)
	return err
}

// The single sender can already own the SYN when its caller disappears.
// Put FIN after a successful late write, never ahead of the SYN. A blocked
// writer can have at most one such in-flight SYN per session.
func (s *Session) finishLateSYN(sid uint32, result <-chan writeResult) {
	select {
	case <-s.die:
	case r := <-result:
		if r.err == nil {
			timer := time.NewTimer(openCloseTimeout)
			defer timer.Stop()
			_, _ = s.writeFrameInternal(newFrame(byte(s.config.Version), cmdFIN, sid), timer.C, CLSDATA)
		}
	}
}

// internal writeFrame version to support deadline used in keepalive
func (s *Session) writeFrameInternal(f Frame, deadline <-chan time.Time, class CLASSID) (int, error) {
	n, err, _ := s.writeFrameStatus(f, deadline, class)
	return n, err
}

// writeFrameStatus reports whether the sender took ownership of the request.
func (s *Session) writeFrameStatus(f Frame, deadline <-chan time.Time, class CLASSID) (int, error, bool) {
	return s.writeFrameChecked(f, deadline, class, nil)
}

func (s *Session) writeFrameChecked(f Frame, deadline <-chan time.Time, class CLASSID, check *openCheck) (int, error, bool) {
	// get result channel from pool
	resultCh := resultChanPool.Get().(chan writeResult)

	// A timeout can return while the sender is still using the frame.
	// Never retain a caller-owned buffer beyond the call.
	if len(f.data) > 0 {
		f.data = append([]byte(nil), f.data...)
	}
	req := writeRequest{
		class:  class,
		frame:  f,
		seq:    atomic.AddUint32(&s.requestID, 1),
		result: resultCh,
		state:  new(atomic.Uint32),
	}
submit:
	select {
	case s.shaper <- req:
	case <-s.die:
		resultChanPool.Put(resultCh)
		return 0, io.ErrClosedPipe, false
	case <-s.chSocketWriteError:
		resultChanPool.Put(resultCh)
		return 0, s.socketWriteError.Load().(error), false
	case <-deadline:
		err := check.expired()
		if err == nil {
			goto submit
		}
		resultChanPool.Put(resultCh)
		return 0, err, false
	}

wait:
	select {
	case result := <-resultCh:
		resultChanPool.Put(resultCh)
		return result.n, result.err, true
	case <-s.die:
		// Cannot recycle channel here - sendLoop may still write to it
		started := !req.state.CompareAndSwap(0, 2)
		return 0, io.ErrClosedPipe, started
	case <-s.chSocketWriteError:
		// Cannot recycle channel here - sendLoop may still write to it
		started := !req.state.CompareAndSwap(0, 2)
		return 0, s.socketWriteError.Load().(error), started
	case <-deadline:
		err := check.expired()
		if err == nil {
			goto wait
		}
		// Do not recycle the channel while sendLoop can still use it.
		started := !req.state.CompareAndSwap(0, 2)
		if started && f.cmd == cmdSYN {
			go s.finishLateSYN(f.sid, resultCh)
		}
		return 0, err, started
	}
}

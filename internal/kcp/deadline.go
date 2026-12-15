package kcp

import (
	"sync"
	"time"
)

// A deadline belongs to the connection, not a single call. Keep the same
// channel across extensions and cancellations so even callers already
// blocked without a timeout are woken when the current deadline expires.
type ioDeadline struct {
	mu      sync.Mutex
	timer   *time.Timer
	expired chan struct{}
}

func (d *ioDeadline) wait() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.expired == nil {
		d.expired = make(chan struct{})
	}
	return d.expired
}

func (d *ioDeadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.timer != nil {
		if !d.timer.Stop() {
			// The callback only closes its own channel and takes no locks.
			<-d.expired
		}
		d.timer = nil
	}
	select {
	case <-d.expired:
		d.expired = nil
	default:
	}
	if t.IsZero() {
		return
	}
	if d.expired == nil {
		d.expired = make(chan struct{})
	}
	expired := d.expired
	if delay := time.Until(t); delay > 0 {
		d.timer = time.AfterFunc(delay, func() { close(expired) })
	} else {
		close(expired)
	}
}

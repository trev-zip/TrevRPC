package trevrpc

import (
	"context"
	"io"
	"sync"
	"time"
)

// requestProbeInterval is how often a requestWatcher looks for resets of the
// request sides that no handler is receiving from. The Rust runtime probes as
// often when it cannot wait for a reset.
const requestProbeInterval = 250 * time.Millisecond

// requestProbeStream is a stream whose client can reset the request side alone,
// which leaves the stream's context, the send side's, as it is.
type requestProbeStream interface {
	// trevrpcRequestProbe returns the transport's receive stream and the
	// watcher of its connection, which is nil if a reset of the request side
	// ends the stream's context anyway. A Read of no bytes returns at once:
	// with the error the request side ended with, if it did, and otherwise
	// with none, whatever is unread.
	trevrpcRequestProbe() (io.Reader, *requestWatcher)
}

// requestWatcher cancels the calls of one connection whose clients reset the
// request side before its end, which abandons the call. Whoever reads the
// requests sees the reset, but a handler that has read all it wants, or is busy
// with something else, does not read. So a timer probes the streams that
// nothing reads from. That costs a call that keeps receiving no goroutine and
// no handover of its messages, and cancels a call up to requestProbeInterval
// after the reset.
//
// The connection's calls share the timer, because starting one can wake a
// thread, which costs more than the rest of the watch: a short call finds it
// running. It stops when an interval passes with every call receiving, so calls
// that wait for their client cost nothing.
//
// The zero value is ready to use.
type requestWatcher struct {
	mu      sync.Mutex
	watches []*requestWatch
	timer   *time.Timer
	// running says that the timer will expire or a sweep is in progress, and
	// wanted that the sweep in progress must start the timer again.
	running bool
	wanted  bool
	// swept is the space the sweep, which only runs once at a time, copies the
	// watches to.
	swept []*requestWatch
}

// requestWatch is the watch of one call. Its methods do nothing on a nil watch.
type requestWatch struct {
	watcher *requestWatcher
	probe   io.Reader
	fail    context.CancelCauseFunc
	// index is where watcher.watches has the watch, -1 if it does not. It is
	// guarded by watcher.mu.
	index int

	// mu is held for a probe, so that it does not run while something reads.
	mu sync.Mutex
	// reading says that a read is in progress, idle that a sweep passed the
	// watch over because of it, and ended that there is nothing left to watch.
	reading bool
	idle    bool
	ended   bool
}

// watchRequest watches the request side of stream until stop, and cancels the
// call with fail once the client resets it. It returns nil for a stream that
// needs no watch.
func watchRequest(stream rpcStream, fail context.CancelCauseFunc) *requestWatch {
	probed, ok := stream.(requestProbeStream)
	if !ok {
		return nil
	}
	probe, watcher := probed.trevrpcRequestProbe()
	if watcher == nil {
		return nil
	}
	w := &requestWatch{watcher: watcher, probe: probe, fail: fail}
	watcher.mu.Lock()
	defer watcher.mu.Unlock()
	w.index = len(watcher.watches)
	watcher.watches = append(watcher.watches, w)
	watcher.startLocked()
	return w
}

// startLocked makes sure that a sweep follows.
func (r *requestWatcher) startLocked() {
	if r.running {
		r.wanted = true
		return
	}
	r.running = true
	if r.timer == nil {
		r.timer = time.AfterFunc(requestProbeInterval, r.sweep)
	} else {
		r.timer.Reset(requestProbeInterval)
	}
}

// sweep probes the calls that nothing reads from. It does so without the lock,
// so that calls start and end meanwhile.
func (r *requestWatcher) sweep() {
	r.mu.Lock()
	r.wanted = false
	r.swept = append(r.swept[:0], r.watches...)
	r.mu.Unlock()

	again := false
	for _, w := range r.swept {
		again = w.check() || again
	}
	clear(r.swept)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.running = false
	if again || r.wanted {
		r.startLocked()
	}
}

// stop ends the watch. It does not wait for a probe in progress.
func (w *requestWatch) stop() {
	if w == nil {
		return
	}
	r := w.watcher
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.index < 0 {
		return
	}
	last := len(r.watches) - 1
	moved := r.watches[last]
	r.watches[w.index], moved.index = moved, w.index
	r.watches[last] = nil
	r.watches = r.watches[:last]
	w.index = -1
}

// check probes the request side unless something reads it, and reports whether
// it must be probed again. If something does, the end of the read sees to that.
func (w *requestWatch) check() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.reading {
		w.idle = true
		return false
	}
	return w.openLocked()
}

// beginRead says that a read of the request side starts.
func (w *requestWatch) beginRead() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.reading = true
	w.mu.Unlock()
}

// endRead says that the read returned err. A read that failed because of a
// reset cancels the call.
func (w *requestWatch) endRead(err error) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reading = false
	if err != nil && !w.openLocked() {
		return
	}
	if w.idle {
		w.idle = false
		w.watcher.mu.Lock()
		w.watcher.startLocked()
		w.watcher.mu.Unlock()
	}
}

// openLocked probes the request side, and reports whether it is still open. It
// ends the watch if not, and cancels the call if the client reset it.
func (w *requestWatch) openLocked() bool {
	if w.ended {
		return false
	}
	_, err := w.probe.Read(nil)
	// A deadline interrupts reads, and says nothing of the client.
	if err == nil || isTimeoutError(err) {
		return true
	}
	w.ended = true
	w.stop()
	if resetByPeer(err) {
		w.fail(requestResetStatus())
	}
	return false
}

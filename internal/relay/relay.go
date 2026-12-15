package relay

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	copyBufSize           = 32 * 1024
	maxHalfCloseDrainWait = 5 * time.Second
)

// ErrIdleTimeout is returned by Proxy when no data flows in either direction for idleTimeout.
var ErrIdleTimeout = errors.New("relay: idle timeout")

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, copyBufSize)
		return &b
	},
}

// CloseWriteConn wraps a net.Conn whose Close() performs a write-side half-close
// (such as *yamux.Stream) so Proxy can propagate EOF/FIN without tearing down reads.
func CloseWriteConn(c net.Conn) net.Conn {
	return closeWriteOnClose{Conn: c}
}

type closeWriteOnClose struct {
	net.Conn
}

func (c closeWriteOnClose) CloseWrite() error {
	return c.Conn.Close()
}

type closeWriter interface {
	CloseWrite() error
}

func closeWrite(c net.Conn) bool {
	cw, ok := c.(closeWriter)
	if !ok {
		return false
	}
	return cw.CloseWrite() == nil
}

// Proxy bidirectionally copies bytes between a and b until both directions reach EOF,
// either side errors, ctx is cancelled, or no traffic flows in either direction for idleTimeout.
// When a connection supports CloseWrite(), an EOF on one direction is propagated as a TCP
// half-close with a bounded drain window so in-flight data in the reverse direction finishes
// cleanly without pinning resources indefinitely.
// Both connections are guaranteed to be closed and all goroutines exited before Proxy returns.
func Proxy(ctx context.Context, a, b net.Conn, idleTimeout time.Duration) error {
	var (
		closeOnce sync.Once
		closed    atomic.Bool
		timedOut  atomic.Bool
	)
	closeBoth := func(fromTimeout bool) {
		closeOnce.Do(func() {
			if fromTimeout {
				timedOut.Store(true)
			}
			closed.Store(true)
			// Force-unblock readers/writers (including yamux streams whose Close is half-close).
			_ = a.SetDeadline(time.Unix(1, 0))
			_ = b.SetDeadline(time.Unix(1, 0))
			_ = a.Close()
			_ = b.Close()
		})
	}
	defer closeBoth(false)

	stopCancel := context.AfterFunc(ctx, func() {
		closeBoth(false)
	})
	defer stopCancel()

	var watchdog *idleWatchdog
	if idleTimeout > 0 {
		watchdog = newIdleWatchdog(idleTimeout, func() {
			closeBoth(true)
		})
		defer watchdog.Stop()
	}

	drainTimeout := maxHalfCloseDrainWait
	if idleTimeout > 0 && idleTimeout < drainTimeout {
		drainTimeout = idleTimeout
	}
	var (
		drainMu      sync.Mutex
		drainTimer   *time.Timer
		drainStopped bool
	)
	armHalfCloseDrain := func() {
		drainMu.Lock()
		if !drainStopped && drainTimer == nil {
			drainTimer = time.AfterFunc(drainTimeout, func() {
				closeBoth(false)
			})
		}
		drainMu.Unlock()
	}
	stopHalfCloseDrain := func() {
		drainMu.Lock()
		drainStopped = true
		if drainTimer != nil {
			drainTimer.Stop()
		}
		drainMu.Unlock()
	}
	defer stopHalfCloseDrain()

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)

	copyDir := func(dst, src net.Conn) {
		defer wg.Done()
		err := copyWithActivity(dst, src, watchdog)
		if err != nil {
			if !closed.Load() {
				errCh <- err
			}
			closeBoth(false)
			return
		}
		// Propagate half-close (FIN) so the reverse direction can finish draining,
		// bounded by drainTimeout to avoid holding slots indefinitely on stalled peers.
		if !closeWrite(dst) {
			closeBoth(false)
			return
		}
		armHalfCloseDrain()
	}

	go copyDir(a, b)
	go copyDir(b, a)

	wg.Wait()
	// Claim closeOnce before stopping timers so a late watchdog callback cannot
	// flip timedOut after clean bidirectional EOF.
	closeBoth(false)
	stopHalfCloseDrain()
	if watchdog != nil {
		watchdog.Stop()
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if timedOut.Load() {
		return ErrIdleTimeout
	}
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func copyWithActivity(dst, src net.Conn, watchdog *idleWatchdog) error {
	bufPtr := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufPtr)
	buf := *bufPtr

	for {
		nr, rerr := src.Read(buf)
		if nr > 0 {
			if watchdog != nil {
				watchdog.Touch()
			}
			nw, werr := writeFull(dst, buf[:nr])
			if nw > 0 && watchdog != nil {
				watchdog.Touch()
			}
			if werr != nil {
				return werr
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				return nil
			}
			return rerr
		}
	}
}

func writeFull(w io.Writer, p []byte) (int, error) {
	total := 0
	for total < len(p) {
		n, err := w.Write(p[total:])
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}

type idleWatchdog struct {
	timeout      time.Duration
	startTime    time.Time
	lastActivity atomic.Int64 // monotonic nanoseconds since startTime

	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
}

func newIdleWatchdog(timeout time.Duration, onTimeout func()) *idleWatchdog {
	w := &idleWatchdog{
		timeout:   timeout,
		startTime: time.Now(),
	}

	var fire func()
	fire = func() {
		w.mu.Lock()
		if w.stopped {
			w.mu.Unlock()
			return
		}
		elapsed := time.Since(w.startTime) - time.Duration(w.lastActivity.Load())
		if elapsed < w.timeout {
			w.timer.Reset(w.timeout - elapsed)
			w.mu.Unlock()
			return
		}
		w.stopped = true
		w.mu.Unlock()
		onTimeout()
	}

	w.mu.Lock()
	w.timer = time.AfterFunc(timeout, fire)
	w.mu.Unlock()
	return w
}

func (w *idleWatchdog) Touch() {
	w.lastActivity.Store(int64(time.Since(w.startTime)))
}

func (w *idleWatchdog) Stop() {
	w.mu.Lock()
	w.stopped = true
	w.timer.Stop()
	w.mu.Unlock()
}

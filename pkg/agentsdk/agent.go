// Package agentsdk provides a gomobile-compatible reverse L4 proxy agent SDK.
// All exported types, fields, and method signatures strictly follow gomobile bind rules.
package agentsdk

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"

	"reverse-proxy-gateway/internal/protocol"
	"reverse-proxy-gateway/internal/relay"
)

const (
	defaultMaxStreams         = 64
	defaultDialTimeoutMs      = 5000
	defaultHandshakeTimeoutMs = 5000
	defaultIdleTimeoutMs      = 60000
	minHandshakePoolSize      = 64
)

// Config configures the reverse proxy agent.
// Durations are expressed in milliseconds (int64) for gomobile bind compatibility.
type Config struct {
	MaxStreams         int
	DialTimeoutMs      int64
	HandshakeTimeoutMs int64
	IdleTimeoutMs      int64
}

// DefaultConfig returns a Config populated with safe default values.
func DefaultConfig() *Config {
	return &Config{
		MaxStreams:         defaultMaxStreams,
		DialTimeoutMs:      defaultDialTimeoutMs,
		HandshakeTimeoutMs: defaultHandshakeTimeoutMs,
		IdleTimeoutMs:      defaultIdleTimeoutMs,
	}
}

// Agent connects to a reverse proxy gateway, accepts multiplexed streams,
// and forwards TCP traffic to requested target hosts.
type Agent struct {
	cfg    Config
	dialFn func(ctx context.Context, network, addr string) (net.Conn, error)

	mu      sync.Mutex
	running bool
	stopped bool
	cancel  context.CancelFunc
	session *yamux.Session
	done    chan struct{}
}

// NewAgent constructs an Agent. If cfg is nil, DefaultConfig() is used.
func NewAgent(cfg *Config) *Agent {
	resolved := *DefaultConfig()
	if cfg != nil {
		if cfg.MaxStreams > 0 {
			resolved.MaxStreams = cfg.MaxStreams
		}
		if cfg.DialTimeoutMs > 0 {
			resolved.DialTimeoutMs = cfg.DialTimeoutMs
		}
		if cfg.HandshakeTimeoutMs > 0 {
			resolved.HandshakeTimeoutMs = cfg.HandshakeTimeoutMs
		}
		if cfg.IdleTimeoutMs > 0 {
			resolved.IdleTimeoutMs = cfg.IdleTimeoutMs
		}
	}
	return &Agent{cfg: resolved}
}

// Start connects to endpoint, authenticates with token, and blocks while serving
// incoming streams until Stop() is called or the session closes.
// Returns nil on graceful Stop() (including if Stop() was already called before Start()),
// or a non-nil error on connection/auth/session failure.
// An Agent instance is single-use once Stop() is called; create a new Agent to restart.
func (a *Agent) Start(token, endpoint string) error {
	if token == "" {
		return errors.New("agentsdk: token is required")
	}
	if endpoint == "" {
		return errors.New("agentsdk: endpoint is required")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		cancel()
		return errors.New("agentsdk: already running")
	}
	if a.stopped {
		a.mu.Unlock()
		cancel()
		return nil
	}
	a.running = true
	a.cancel = cancel
	a.done = done
	a.mu.Unlock()

	var streamWg sync.WaitGroup
	var session *yamux.Session

	defer func() {
		cancel()
		if session != nil {
			_ = session.Close()
		}
		streamWg.Wait()

		a.mu.Lock()
		a.running = false
		a.session = nil
		a.cancel = nil
		a.mu.Unlock()

		close(done)
	}()

	handshakeTimeout := time.Duration(a.cfg.HandshakeTimeoutMs) * time.Millisecond
	dialer := net.Dialer{Timeout: handshakeTimeout}
	rawConn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		if a.isStopped() {
			return nil
		}
		return err
	}

	_ = rawConn.SetDeadline(time.Now().Add(handshakeTimeout))
	stopHandshakeClose := context.AfterFunc(ctx, func() {
		_ = rawConn.SetDeadline(time.Unix(1, 0))
		_ = rawConn.Close()
	})

	if err := protocol.WriteAuthRequest(rawConn, token); err != nil {
		stopHandshakeClose()
		_ = rawConn.Close()
		if a.isStopped() {
			return nil
		}
		return err
	}
	if err := protocol.ReadStatus(rawConn); err != nil {
		stopHandshakeClose()
		_ = rawConn.Close()
		if a.isStopped() {
			return nil
		}
		return err
	}
	if err := rawConn.SetDeadline(time.Time{}); err != nil {
		stopHandshakeClose()
		_ = rawConn.Close()
		if a.isStopped() {
			return nil
		}
		return err
	}
	if !stopHandshakeClose() {
		_ = rawConn.Close()
		return nil
	}

	session, err = yamux.Client(rawConn, newYamuxConfig())
	if err != nil {
		_ = rawConn.Close()
		return err
	}

	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		_ = session.Close()
		return nil
	}
	a.session = session
	a.mu.Unlock()

	sem := make(chan struct{}, a.cfg.MaxStreams)
	handshakeSem := make(chan struct{}, max(a.cfg.MaxStreams*2, minHandshakePoolSize))

	for {
		stream, err := session.AcceptStream()
		if err != nil {
			if a.isStopped() {
				return nil
			}
			return err
		}

		select {
		case handshakeSem <- struct{}{}:
			streamWg.Add(1)
			go func(s *yamux.Stream) {
				defer func() {
					<-handshakeSem
					streamWg.Done()
				}()
				a.handleStream(ctx, s, sem)
			}(stream)
		default:
			// Hard backpressure when overwhelmed: do not spawn unbounded goroutines.
			_ = stream.SetDeadline(time.Unix(1, 0))
			_ = stream.Close()
		}
	}
}

// Stop gracefully closes the active session, cancels in-flight dials and relays,
// and waits until all active stream goroutines have exited.
// Safe to call concurrently, repeatedly, or before Start() (in which case a subsequent
// Start() returns nil immediately without connecting).
func (a *Agent) Stop() {
	a.mu.Lock()
	a.stopped = true
	cancel := a.cancel
	sess := a.session
	done := a.done
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if sess != nil {
		_ = sess.Close()
	}
	if done != nil {
		<-done
	}
}

func (a *Agent) isStopped() bool {
	a.mu.Lock()
	stopped := a.stopped
	a.mu.Unlock()
	return stopped
}

func newYamuxConfig() *yamux.Config {
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	cfg.EnableKeepAlive = true
	cfg.KeepAliveInterval = 15 * time.Second
	cfg.StreamOpenTimeout = 10 * time.Second
	cfg.StreamCloseTimeout = 10 * time.Second
	cfg.ConnectionWriteTimeout = 10 * time.Second
	cfg.AcceptBacklog = 256
	return cfg
}

func (a *Agent) handleStream(ctx context.Context, stream *yamux.Stream, sem chan struct{}) {
	defer func() {
		_ = stream.SetDeadline(time.Unix(1, 0))
		_ = stream.Close()
	}()

	handshakeTimeout := time.Duration(a.cfg.HandshakeTimeoutMs) * time.Millisecond
	dialTimeout := time.Duration(a.cfg.DialTimeoutMs) * time.Millisecond
	idleTimeout := time.Duration(a.cfg.IdleTimeoutMs) * time.Millisecond

	_ = stream.SetDeadline(time.Now().Add(handshakeTimeout))
	targetAddr, err := protocol.ReadConnectRequest(stream)
	if err != nil {
		if errors.Is(err, protocol.ErrInvalidAddr) || errors.Is(err, protocol.ErrLineTooLong) {
			_ = protocol.WriteStatusErr(stream, protocol.ErrCodeInvalid, err.Error())
		}
		return
	}

	// Non-blocking concurrency limit check.
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	default:
		_ = protocol.WriteStatusErr(stream, protocol.ErrCodeBusy, "max concurrent streams reached")
		return
	}

	// Watch the stream for early peer close/FIN while dialing the target.
	// The gateway never forwards client bytes until after receiving OK\n, so any
	// Read completion before Dial returns indicates peer abort or protocol violation.
	dialCtx, cancelDial := context.WithCancel(ctx)
	var (
		dialDone    atomic.Bool
		peerAborted atomic.Bool
	)
	watchDone := make(chan struct{})
	_ = stream.SetReadDeadline(time.Time{})
	go func() {
		defer close(watchDone)
		var b [1]byte
		_, rerr := stream.Read(b[:])
		var ne net.Error
		isOurStop := dialDone.Load() && errors.As(rerr, &ne) && ne.Timeout()
		if !isOurStop {
			peerAborted.Store(true)
			cancelDial()
		}
	}()

	dialContext := a.dialFn
	if dialContext == nil {
		dialer := net.Dialer{Timeout: dialTimeout}
		dialContext = dialer.DialContext
	}
	targetConn, err := dialContext(dialCtx, "tcp", targetAddr)

	// Stop the stream watcher synchronously before reusing stream for writes/relay.
	dialDone.Store(true)
	_ = stream.SetReadDeadline(time.Unix(1, 0))
	<-watchDone
	cancelDial()

	if err != nil {
		if !peerAborted.Load() && ctx.Err() == nil {
			_ = stream.SetWriteDeadline(time.Now().Add(handshakeTimeout))
			_ = protocol.WriteStatusErr(stream, protocol.ErrCodeDial, err.Error())
		}
		return
	}
	defer func() { _ = targetConn.Close() }()

	if peerAborted.Load() || ctx.Err() != nil {
		return
	}

	_ = stream.SetReadDeadline(time.Time{})
	_ = stream.SetWriteDeadline(time.Now().Add(handshakeTimeout))
	if err := protocol.WriteStatusOK(stream); err != nil {
		return
	}
	if err := stream.SetDeadline(time.Time{}); err != nil {
		return
	}

	_ = relay.Proxy(ctx, relay.CloseWriteConn(stream), targetConn, idleTimeout)
}

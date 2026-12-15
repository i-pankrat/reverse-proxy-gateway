package gateway

import (
	"bufio"
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/hashicorp/yamux"

	"reverse-proxy-gateway/internal/protocol"
	"reverse-proxy-gateway/internal/relay"
)

const (
	maxConcurrentAgentHandshakes = 32
	acceptBackoffInitial         = 5 * time.Millisecond
	acceptBackoffMax             = time.Second
)

// Server exposes an HTTP CONNECT proxy endpoint and a dedicated TCP endpoint for the agent.
type Server struct {
	cfg Config

	proxyLn   net.Listener
	agentLn   net.Listener
	httpSrv   *http.Server
	tunnelSem chan struct{}

	registry agentRegistry

	baseCtx context.Context
	cancel  context.CancelFunc

	mu           sync.Mutex
	started      bool
	closing      bool
	shutdownDone chan struct{}
	wg           sync.WaitGroup
}

// New validates cfg and creates a Gateway Server ready to be started.
func New(cfg Config) (*Server, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:          cfg,
		tunnelSem:    make(chan struct{}, cfg.MaxTunnels),
		baseCtx:      baseCtx,
		cancel:       cancel,
		shutdownDone: make(chan struct{}),
	}
	s.httpSrv = &http.Server{
		Handler:           http.HandlerFunc(s.handleHTTP),
		ReadHeaderTimeout: cfg.HandshakeTimeout,
		BaseContext:       func(net.Listener) context.Context { return s.baseCtx },
	}
	return s, nil
}

// Start binds both proxy and agent listeners and starts serving in background goroutines.
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return errors.New("gateway: already started")
	}
	if s.closing {
		return errors.New("gateway: already shut down")
	}

	proxyLn, err := net.Listen("tcp", s.cfg.ProxyAddr)
	if err != nil {
		return err
	}
	agentLn, err := net.Listen("tcp", s.cfg.AgentAddr)
	if err != nil {
		_ = proxyLn.Close()
		return err
	}

	s.proxyLn = proxyLn
	s.agentLn = agentLn
	s.started = true

	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		s.acceptAgents()
	}()
	go func() {
		defer s.wg.Done()
		if err := s.httpSrv.Serve(s.proxyLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.cfg.Logger.Error("http proxy server stopped with error", "err", err)
		}
	}()

	return nil
}

// ProxyAddr returns the bound HTTP CONNECT listener address (empty before Start).
func (s *Server) ProxyAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proxyLn == nil {
		return ""
	}
	return s.proxyLn.Addr().String()
}

// AgentAddr returns the bound agent TCP listener address (empty before Start).
func (s *Server) AgentAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.agentLn == nil {
		return ""
	}
	return s.agentLn.Addr().String()
}

// Shutdown gracefully stops listeners, closes the active agent session and tunnels,
// and waits for all goroutines to exit within ctx. Concurrent callers wait for the
// same shutdown to complete (or for their own ctx to expire).
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		done := s.shutdownDone
		s.mu.Unlock()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.closing = true
	agentLn := s.agentLn
	started := s.started
	done := s.shutdownDone
	s.mu.Unlock()

	s.cancel()
	s.registry.Close()

	var shutdownErr error
	if agentLn != nil {
		if err := agentLn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			shutdownErr = err
		}
	}
	if started {
		if err := s.httpSrv.Shutdown(ctx); err != nil {
			if shutdownErr == nil {
				shutdownErr = err
			}
			// Force-close remaining HTTP connections so Serve() and s.wg.Wait() exit promptly.
			_ = s.httpSrv.Close()
		}
	}

	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) trackGoroutine() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.wg.Add(1)
	return true
}

func (s *Server) acceptAgents() {
	authSem := make(chan struct{}, maxConcurrentAgentHandshakes)
	var backoff time.Duration

	for {
		conn, err := s.agentLn.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || s.baseCtx.Err() != nil {
				return
			}
			if backoff == 0 {
				backoff = acceptBackoffInitial
			} else {
				backoff = min(backoff*2, acceptBackoffMax)
			}
			s.cfg.Logger.Warn("agent accept error", "err", err, "retry_in", backoff)
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-s.baseCtx.Done():
				timer.Stop()
				return
			}
			continue
		}
		backoff = 0

		select {
		case authSem <- struct{}{}:
		default:
			_ = conn.Close()
			s.cfg.Logger.Warn("agent handshake limit reached, dropping connection", "remote", conn.RemoteAddr().String())
			continue
		}

		if !s.trackGoroutine() {
			<-authSem
			_ = conn.Close()
			return
		}
		go func(c net.Conn) {
			defer s.wg.Done()
			var releaseOnce sync.Once
			releaseAuth := func() {
				releaseOnce.Do(func() { <-authSem })
			}
			defer releaseAuth()
			s.handleAgentConn(c, releaseAuth)
		}(conn)
	}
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

func (s *Server) handleAgentConn(conn net.Conn, releaseAuth func()) {
	stopClose := context.AfterFunc(s.baseCtx, func() {
		_ = conn.Close()
	})
	defer stopClose()

	_ = conn.SetDeadline(time.Now().Add(s.cfg.HandshakeTimeout))
	token, err := protocol.ReadAuthRequest(conn)
	if err != nil {
		_ = protocol.WriteStatusErr(conn, protocol.ErrCodeUnauth, "malformed auth")
		_ = conn.Close()
		return
	}

	if subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AuthToken)) != 1 {
		_ = protocol.WriteStatusErr(conn, protocol.ErrCodeUnauth, "invalid token")
		_ = conn.Close()
		s.cfg.Logger.Warn("agent auth rejected", "remote", conn.RemoteAddr().String())
		return
	}

	if err := protocol.WriteStatusOK(conn); err != nil {
		_ = conn.Close()
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return
	}

	sess, err := yamux.Server(conn, newYamuxConfig())
	if err != nil {
		_ = conn.Close()
		return
	}

	// Auth handshake succeeded; free the unauthenticated handshake slot.
	releaseAuth()

	// If Shutdown started concurrently right before registration, tear down immediately.
	if s.baseCtx.Err() != nil {
		_ = sess.Close()
		return
	}

	s.registry.Replace(sess)
	s.cfg.Logger.Info("agent connected", "remote", conn.RemoteAddr().String())

	select {
	case <-sess.CloseChan():
	case <-s.baseCtx.Done():
		_ = sess.Close()
	}

	s.registry.ClearIfMatches(sess)
	s.cfg.Logger.Info("agent disconnected", "remote", conn.RemoteAddr().String())
}

func (s *Server) handleHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		http.Error(w, "only CONNECT method is supported", http.StatusMethodNotAllowed)
		return
	}

	target := r.URL.Host
	if target == "" {
		target = r.Host
	}
	if err := protocol.ValidateTargetAddr(target); err != nil {
		http.Error(w, "invalid target host:port", http.StatusBadRequest)
		return
	}

	sess := s.registry.Get()
	if sess == nil {
		http.Error(w, "no active agent connected", http.StatusServiceUnavailable)
		return
	}

	select {
	case s.tunnelSem <- struct{}{}:
		defer func() { <-s.tunnelSem }()
	default:
		http.Error(w, "gateway tunnel limit reached", http.StatusServiceUnavailable)
		return
	}

	stream, err := sess.OpenStream()
	if err != nil {
		if sess.IsClosed() {
			http.Error(w, "agent session unavailable", http.StatusServiceUnavailable)
		} else {
			http.Error(w, "failed to open agent stream", http.StatusBadGateway)
		}
		return
	}

	abortStream := func() {
		_ = stream.SetDeadline(time.Unix(1, 0))
		_ = stream.Close()
	}

	// Set handshake deadline BEFORE registering context.AfterFunc so an immediate
	// cancellation cannot have its expired deadline overwritten by a future deadline.
	_ = stream.SetDeadline(time.Now().Add(s.cfg.HandshakeTimeout))
	stopStreamCancel := context.AfterFunc(r.Context(), abortStream)

	if err := protocol.WriteConnectRequest(stream, target); err != nil {
		stopStreamCancel()
		abortStream()
		if r.Context().Err() == nil {
			http.Error(w, "failed to send connect request to agent", http.StatusBadGateway)
		}
		return
	}

	if err := protocol.ReadStatus(stream); err != nil {
		stopStreamCancel()
		abortStream()
		if r.Context().Err() != nil {
			return
		}
		var protoErr *protocol.Error
		if errors.As(err, &protoErr) {
			switch protoErr.Code {
			case protocol.ErrCodeBusy:
				http.Error(w, "agent concurrency limit reached", http.StatusServiceUnavailable)
			case protocol.ErrCodeInvalid:
				http.Error(w, "invalid target address", http.StatusBadRequest)
			default:
				http.Error(w, "agent failed to connect to target", http.StatusBadGateway)
			}
			return
		}
		http.Error(w, "failed to read agent connect status", http.StatusBadGateway)
		return
	}

	// Disarm client-disconnect hook before Hijack; once hijacked, s.baseCtx owns teardown.
	if !stopStreamCancel() {
		abortStream()
		return
	}

	if err := stream.SetDeadline(time.Time{}); err != nil {
		abortStream()
		http.Error(w, "stream setup error", http.StatusBadGateway)
		return
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		abortStream()
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}

	if !s.trackGoroutine() {
		abortStream()
		http.Error(w, "gateway is shutting down", http.StatusServiceUnavailable)
		return
	}
	defer s.wg.Done()

	clientConn, brw, err := hj.Hijack()
	if err != nil {
		abortStream()
		return
	}

	_ = clientConn.SetWriteDeadline(time.Now().Add(s.cfg.HandshakeTimeout))
	stopWriteClose := context.AfterFunc(s.baseCtx, func() {
		_ = clientConn.SetWriteDeadline(time.Unix(1, 0))
		_ = clientConn.Close()
	})
	_, writeErr := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
	if !stopWriteClose() || writeErr != nil {
		_ = clientConn.Close()
		abortStream()
		return
	}
	if err := clientConn.SetWriteDeadline(time.Time{}); err != nil {
		_ = clientConn.Close()
		abortStream()
		return
	}

	var srcConn net.Conn = clientConn
	if brw != nil && brw.Reader.Buffered() > 0 {
		srcConn = &bufferedConn{Conn: clientConn, r: brw.Reader}
	}

	_ = relay.Proxy(s.baseCtx, srcConn, relay.CloseWriteConn(stream), s.cfg.IdleTimeout)
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func (c *bufferedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

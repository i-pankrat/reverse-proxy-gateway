package gateway

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"reverse-proxy-gateway/internal/protocol"
)

func newTestGateway(t *testing.T, handshakeTimeout time.Duration) *Server {
	t.Helper()
	srv, err := New(Config{
		ProxyAddr:        "127.0.0.1:0",
		AgentAddr:        "127.0.0.1:0",
		AuthToken:        "test-token",
		HandshakeTimeout: handshakeTimeout,
		IdleTimeout:      2 * time.Second,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("gateway.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("gateway.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("gateway.Shutdown: %v", err)
		}
	})
	return srv
}

func TestGatewayConfigValidation(t *testing.T) {
	for _, tok := range []string{"", "has space", "has\nnewline", "has\ttab"} {
		if _, err := New(Config{AuthToken: tok}); err == nil {
			t.Fatalf("expected error for invalid auth token %q", tok)
		}
	}
}

func TestGatewayHTTPValidationAndNoAgent(t *testing.T) {
	srv := newTestGateway(t, time.Second)

	cases := []struct {
		name       string
		rawReq     string
		wantStatus int
	}{
		{
			name:       "non-CONNECT rejected with 405",
			rawReq:     "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "invalid CONNECT host without port rejected with 400",
			rawReq:     "CONNECT example.com HTTP/1.1\r\nHost: example.com\r\n\r\n",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "valid CONNECT with no active agent returns 503",
			rawReq:     "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n",
			wantStatus: http.StatusServiceUnavailable,
		},
		{
			name:       "valid CONNECT uses request-target when Host header omits port",
			rawReq:     "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n",
			wantStatus: http.StatusServiceUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", srv.ProxyAddr(), time.Second)
			if err != nil {
				t.Fatalf("dial proxy: %v", err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

			if _, err := io.WriteString(conn, tc.rawReq); err != nil {
				t.Fatalf("write request: %v", err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
			if err != nil {
				t.Fatalf("ReadResponse: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

func TestGatewayAgentHandshakeTimeout(t *testing.T) {
	srv := newTestGateway(t, 100*time.Millisecond)

	conn, err := net.DialTimeout("tcp", srv.AgentAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial agent endpoint: %v", err)
	}
	defer conn.Close()

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 128)
	// Gateway should either write an error frame and close, or close immediately.
	for {
		_, err = conn.Read(buf)
		if err != nil {
			break
		}
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("gateway did not close hung agent connection within HandshakeTimeout")
	}
}

func TestGatewayConcurrentShutdownAndExpiredContext(t *testing.T) {
	srv, err := New(Config{
		ProxyAddr:        "127.0.0.1:0",
		AgentAddr:        "127.0.0.1:0",
		AuthToken:        "test-token",
		HandshakeTimeout: time.Second,
		IdleTimeout:      time.Second,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Concurrent Shutdown calls must both wait cleanly and never panic/race.
	var wg sync.WaitGroup
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := srv.Shutdown(ctx); err != nil {
				t.Errorf("concurrent Shutdown failed: %v", err)
			}
		}()
	}
	wg.Wait()

	// Shutdown with an already-expired context must force-close httpSrv and not hang.
	srv2, err := New(Config{
		ProxyAddr:        "127.0.0.1:0",
		AgentAddr:        "127.0.0.1:0",
		AuthToken:        "test-token",
		HandshakeTimeout: time.Second,
		IdleTimeout:      time.Second,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New srv2: %v", err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatalf("Start srv2: %v", err)
	}
	expiredCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = srv2.Shutdown(expiredCtx)

	select {
	case <-srv2.shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("srv2 did not finish shutdown goroutines after expired ctx")
	}
}

func TestGatewayClientAbortUnblocksYamuxHandshake(t *testing.T) {
	srv := newTestGateway(t, 5*time.Second)

	// Connect a mock yamux agent that accepts a stream and intentionally stalls before replying OK/ERR.
	rawAgentConn, err := net.DialTimeout("tcp", srv.AgentAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial agent port: %v", err)
	}
	defer rawAgentConn.Close()
	if err := protocol.WriteAuthRequest(rawAgentConn, "test-token"); err != nil {
		t.Fatalf("WriteAuthRequest: %v", err)
	}
	if err := protocol.ReadStatus(rawAgentConn); err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	agentSess, err := yamux.Client(rawAgentConn, newYamuxConfig())
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer agentSess.Close()

	streamSeenEOF := make(chan struct{})
	go func() {
		st, err := agentSess.AcceptStream()
		if err != nil {
			return
		}
		defer st.Close()
		_, _ = protocol.ReadConnectRequest(st)
		// Wait for gateway to abort/close stream when HTTP client disconnects.
		var b [1]byte
		_, _ = st.Read(b[:])
		close(streamSeenEOF)
	}()

	// Wait until gateway registers the agent session.
	deadline := time.Now().Add(2 * time.Second)
	for srv.registry.Get() == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	// Send CONNECT and immediately disconnect the HTTP client.
	clientConn, err := net.DialTimeout("tcp", srv.ProxyAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	if _, err := io.WriteString(clientConn, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	_ = clientConn.Close()

	// Mock agent must observe stream FIN promptly (well under the 5s HandshakeTimeout).
	select {
	case <-streamSeenEOF:
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not abort yamux stream promptly after HTTP client disconnect")
	}
}

func TestAgentRegistryLockFreeConcurrency(t *testing.T) {
	var reg agentRegistry
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				c1, c2 := net.Pipe()
				sess, err := yamux.Client(c1, newYamuxConfig())
				if err != nil {
					_ = c1.Close()
					_ = c2.Close()
					continue
				}
				reg.Replace(sess)
				_ = reg.Get()
				reg.ClearIfMatches(sess)
				_ = sess.Close()
				_ = c2.Close()
			}
		}()
	}
	wg.Wait()
	reg.Close()
	if reg.Get() != nil {
		t.Fatal("expected nil session after Close")
	}
}

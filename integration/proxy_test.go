package integration

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync"
	"testing"
	"time"

	"reverse-proxy-gateway/internal/gateway"
	"reverse-proxy-gateway/pkg/agentsdk"
)

const testToken = "integration-secret-token"

func startGateway(t *testing.T) *gateway.Server {
	t.Helper()
	srv, err := gateway.New(gateway.Config{
		ProxyAddr:        "127.0.0.1:0",
		AgentAddr:        "127.0.0.1:0",
		AuthToken:        testToken,
		HandshakeTimeout: 3 * time.Second,
		IdleTimeout:      5 * time.Second,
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
		_ = srv.Shutdown(ctx)
	})
	return srv
}

func startAgent(t *testing.T, endpoint, token string, cfg *agentsdk.Config) (*agentsdk.Agent, <-chan error) {
	t.Helper()
	agent := agentsdk.NewAgent(cfg)
	errCh := make(chan error, 1)
	go func() {
		errCh <- agent.Start(token, endpoint)
	}()
	t.Cleanup(func() {
		agent.Stop()
	})
	return agent, errCh
}

func waitForProxyReady(t *testing.T, proxyAddr, targetAddr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, status, err := rawConnect(proxyAddr, targetAddr)
		if err == nil && status == http.StatusOK {
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
				_ = tc.SetReadDeadline(time.Now().Add(time.Second))
				_, _ = io.Copy(io.Discard, tc)
			}
			_ = conn.Close()
			return
		}
		if conn != nil {
			_ = conn.Close()
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for agent to connect to gateway")
}

func rawConnect(proxyAddr, targetAddr string) (net.Conn, int, error) {
	conn, err := net.DialTimeout("tcp", proxyAddr, time.Second)
	if err != nil {
		return nil, 0, err
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", targetAddr, targetAddr)
	if _, err := io.WriteString(conn, req); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, resp.StatusCode, nil
}

func newProxyHTTPClient(t *testing.T, targetSrv *httptest.Server, proxyAddr string) *http.Client {
	t.Helper()
	proxyURL, err := url.Parse("http://" + proxyAddr)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	transport := targetSrv.Client().Transport.(*http.Transport).Clone()
	transport.Proxy = http.ProxyURL(proxyURL)
	return &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}
}

func TestEndToEndHTTPSProxy(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			_, _ = io.WriteString(w, "hello-from-tls-target")
		case http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			_, _ = w.Write(body)
		}
	}))
	defer target.Close()

	gw := startGateway(t)
	agent, errCh := startAgent(t, gw.AgentAddr(), testToken, nil)

	targetURL, _ := url.Parse(target.URL)
	waitForProxyReady(t, gw.ProxyAddr(), targetURL.Host)

	client := newProxyHTTPClient(t, target, gw.ProxyAddr())
	defer client.CloseIdleConnections()

	// Single GET check
	resp, err := client.Get(target.URL + "/ping")
	if err != nil {
		t.Fatalf("GET via proxy: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello-from-tls-target" {
		t.Fatalf("unexpected GET response: status=%d body=%q", resp.StatusCode, string(body))
	}

	// Parallel POST requests through multiplexed streams
	const workers = 5
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			payload := fmt.Sprintf("parallel-payload-%d", id)
			r, err := client.Post(target.URL+"/echo", "text/plain", bytes.NewBufferString(payload))
			if err != nil {
				t.Errorf("worker %d POST failed: %v", id, err)
				return
			}
			got, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if r.StatusCode != http.StatusOK || string(got) != payload {
				t.Errorf("worker %d unexpected response: status=%d body=%q", id, r.StatusCode, string(got))
			}
		}(i)
	}
	wg.Wait()

	agent.Stop()
	if err := <-errCh; err != nil {
		t.Fatalf("agent.Start returned error on graceful Stop: %v", err)
	}
}

func TestConcurrencyLimitEnforcement(t *testing.T) {
	// Raw TCP echo/hold server so we can deterministically hold streams open.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target: %v", err)
	}
	defer ln.Close()

	releaseCh := make(chan struct{})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				<-releaseCh
			}(c)
		}
	}()

	gw := startGateway(t)
	cfg := &agentsdk.Config{
		MaxStreams:         1,
		DialTimeoutMs:      2000,
		HandshakeTimeoutMs: 2000,
		IdleTimeoutMs:      5000,
	}
	_, _ = startAgent(t, gw.AgentAddr(), testToken, cfg)

	// Hold the single allowed stream open.
	var heldConn net.Conn
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, status, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
		if err == nil && status == http.StatusOK {
			heldConn = c
			break
		}
		if c != nil {
			_ = c.Close()
		}
		time.Sleep(25 * time.Millisecond)
	}
	if heldConn == nil {
		t.Fatal("failed to open first stream")
	}

	// Second concurrent CONNECT must be rejected with 503 Service Unavailable.
	c2, status2, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
	if err != nil {
		_ = heldConn.Close()
		t.Fatalf("second CONNECT transport error: %v", err)
	}
	if c2 != nil {
		_ = c2.Close()
	}
	if status2 != http.StatusServiceUnavailable {
		_ = heldConn.Close()
		t.Fatalf("expected 503 when concurrency limit reached, got %d", status2)
	}

	// Release held stream and verify semaphore slot is freed.
	_ = heldConn.Close()
	close(releaseCh)

	deadline = time.Now().Add(3 * time.Second)
	recovered := false
	for time.Now().Before(deadline) {
		c3, status3, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
		if err == nil && status3 == http.StatusOK {
			_ = c3.Close()
			recovered = true
			break
		}
		if c3 != nil {
			_ = c3.Close()
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !recovered {
		t.Fatal("semaphore slot was not released after closing active stream")
	}
}

func TestAgentGracefulStopWithActiveTunnel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}(c)
		}
	}()

	gw := startGateway(t)
	baselineGoroutines := runtime.NumGoroutine()

	agent, errCh := startAgent(t, gw.AgentAddr(), testToken, nil)
	waitForProxyReady(t, gw.ProxyAddr(), ln.Addr().String())

	activeConn, status, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
	if err != nil || status != http.StatusOK {
		t.Fatalf("failed to establish active tunnel: status=%d err=%v", status, err)
	}
	defer activeConn.Close()

	// Stop agent while tunnel is open.
	agent.Stop()
	// Idempotent second call must not panic or block.
	agent.Stop()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("agent.Start returned error on Stop: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("agent.Start did not return after Stop()")
	}

	// Active client connection must be closed promptly.
	_ = activeConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if _, err := activeConn.Read(buf); err == nil {
		t.Fatal("expected active tunnel to close after agent.Stop()")
	}

	// Subsequent CONNECT must return 503 because no agent is active.
	c, status, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
	if err != nil {
		t.Fatalf("CONNECT after Stop transport error: %v", err)
	}
	if c != nil {
		_ = c.Close()
	}
	if status != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after agent Stop, got %d", status)
	}

	// Give runtime a moment to park finished goroutines and verify no unbounded leaks.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baselineGoroutines+2 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("possible goroutine leak: baseline=%d current=%d", baselineGoroutines, runtime.NumGoroutine())
}

func TestGatewayGracefulShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}(c)
		}
	}()

	gw := startGateway(t)
	_, agentErrCh := startAgent(t, gw.AgentAddr(), testToken, nil)
	waitForProxyReady(t, gw.ProxyAddr(), ln.Addr().String())

	activeConn, status, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
	if err != nil || status != http.StatusOK {
		t.Fatalf("failed to open tunnel: status=%d err=%v", status, err)
	}
	defer activeConn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := gw.Shutdown(ctx); err != nil {
		t.Fatalf("gateway.Shutdown: %v", err)
	}

	select {
	case <-agentErrCh:
	case <-time.After(3 * time.Second):
		t.Fatal("agent.Start did not exit after gateway shutdown")
	}
}

func TestAgentAuthRejectionAndReplacement(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()
	targetURL, _ := url.Parse(target.URL)

	gw := startGateway(t)
	_, errCh1 := startAgent(t, gw.AgentAddr(), testToken, nil)
	waitForProxyReady(t, gw.ProxyAddr(), targetURL.Host)

	// Invalid token must fail auth and must NOT disconnect agent1.
	badAgent := agentsdk.NewAgent(nil)
	if err := badAgent.Start("wrong-token", gw.AgentAddr()); err == nil {
		t.Fatal("expected error when starting agent with wrong token")
	}

	client := newProxyHTTPClient(t, target, gw.ProxyAddr())
	defer client.CloseIdleConnections()
	resp, err := client.Get(target.URL)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("existing agent should stay active after rejected auth: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Valid second agent replaces agent1 cleanly.
	_, _ = startAgent(t, gw.AgentAddr(), testToken, nil)
	select {
	case <-errCh1:
	case <-time.After(3 * time.Second):
		t.Fatal("previous agent session was not closed when new valid agent connected")
	}

	// Traffic should flow through agent2.
	resp2, err := client.Get(target.URL)
	if err != nil {
		t.Fatalf("GET via replacement agent failed: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("got status %d, want 200", resp2.StatusCode)
	}
}

func TestUnreachableTargetReturns502AndFreesSlot(t *testing.T) {
	// Grab an unused local port by binding and immediately closing.
	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen temp: %v", err)
	}
	closedAddr := closedLn.Addr().String()
	_ = closedLn.Close()

	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	gw := startGateway(t)
	cfg := &agentsdk.Config{
		MaxStreams:         1,
		DialTimeoutMs:      1000,
		HandshakeTimeoutMs: 2000,
		IdleTimeoutMs:      5000,
	}
	_, _ = startAgent(t, gw.AgentAddr(), testToken, cfg)

	// Wait until the agent is registered (503 -> 502 on unreachable target) without
	// occupying the single concurrency slot with a separate readiness probe.
	var status int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, st, err := rawConnect(gw.ProxyAddr(), closedAddr)
		if err != nil {
			t.Fatalf("CONNECT to closed target transport error: %v", err)
		}
		if c != nil {
			_ = c.Close()
		}
		status = st
		if st != http.StatusServiceUnavailable {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if status != http.StatusBadGateway {
		t.Fatalf("expected 502 for unreachable target, got %d", status)
	}

	// Verify the single semaphore slot was released and a valid target still works.
	client := newProxyHTTPClient(t, target, gw.ProxyAddr())
	defer client.CloseIdleConnections()
	var resp *http.Response
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err = client.Get(target.URL)
		if err == nil && resp.StatusCode == http.StatusOK {
			break
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("subsequent GET after failed dial failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got status %d, want 200", resp.StatusCode)
	}
}

func TestEndToEndTCPHalfClose(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				req, err := io.ReadAll(conn)
				if err != nil || len(req) == 0 {
					return
				}
				_, _ = conn.Write(bytes.ToUpper(req))
			}(c)
		}
	}()

	gw := startGateway(t)
	_, _ = startAgent(t, gw.AgentAddr(), testToken, nil)
	waitForProxyReady(t, gw.ProxyAddr(), ln.Addr().String())

	conn, status, err := rawConnect(gw.ProxyAddr(), ln.Addr().String())
	if err != nil || status != http.StatusOK {
		t.Fatalf("CONNECT failed: status=%d err=%v", status, err)
	}
	defer conn.Close()

	if _, err := io.WriteString(conn, "ping-half-close"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read response after CloseWrite: %v", err)
	}
	if string(resp) != "PING-HALF-CLOSE" {
		t.Fatalf("got %q, want %q", string(resp), "PING-HALF-CLOSE")
	}
}

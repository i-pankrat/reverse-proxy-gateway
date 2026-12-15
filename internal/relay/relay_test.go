package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestProxyBidirectionalTransfer(t *testing.T) {
	clientSide, proxyA := net.Pipe()
	proxyB, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	done := make(chan error, 1)
	go func() {
		done <- Proxy(context.Background(), proxyA, proxyB, time.Second)
	}()

	payload := []byte("hello reverse proxy")
	errCh := make(chan error, 1)
	go func() {
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(serverSide, buf); err != nil {
			errCh <- err
			return
		}
		_, err := serverSide.Write(bytes.ToUpper(buf))
		errCh <- err
	}()

	if _, err := clientSide.Write(payload); err != nil {
		t.Fatalf("client write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(clientSide, got); err != nil {
		t.Fatalf("client read: %v", err)
	}
	if string(got) != "HELLO REVERSE PROXY" {
		t.Fatalf("got %q, want %q", string(got), "HELLO REVERSE PROXY")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("server side error: %v", err)
	}

	_ = clientSide.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil on clean EOF close, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Proxy did not exit after peer close")
	}
}

func TestProxyIdleTimeoutClosesInactiveTunnel(t *testing.T) {
	clientSide, proxyA := net.Pipe()
	proxyB, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- Proxy(context.Background(), proxyA, proxyB, 80*time.Millisecond)
	}()

	select {
	case err := <-done:
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("expected ErrIdleTimeout, got %v", err)
		}
		if elapsed := time.Since(start); elapsed < 50*time.Millisecond || elapsed > time.Second {
			t.Fatalf("unexpected idle close duration: %v", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("Proxy did not close on idle timeout")
	}
}

func TestProxyIdleTimeoutResetsOnUnidirectionalTraffic(t *testing.T) {
	clientSide, proxyA := net.Pipe()
	proxyB, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- Proxy(ctx, proxyA, proxyB, 120*time.Millisecond)
	}()

	// Drain on client side while server writes every 40ms for 280ms (> 2x idleTimeout).
	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 64)
		total := 0
		for total < 7*4 {
			n, err := clientSide.Read(buf)
			if err != nil {
				readDone <- err
				return
			}
			total += n
		}
		readDone <- nil
	}()

	for i := 0; i < 7; i++ {
		time.Sleep(40 * time.Millisecond)
		if _, err := serverSide.Write([]byte("ping")); err != nil {
			t.Fatalf("write %d failed prematurely: %v", i, err)
		}
	}

	if err := <-readDone; err != nil {
		t.Fatalf("client read failed prematurely: %v", err)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Proxy did not exit after context cancellation")
	}
}

func newTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	client, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server := <-accepted
	return client.(*net.TCPConn), server.(*net.TCPConn)
}

func TestProxyPreservesTCPHalfClose(t *testing.T) {
	clientSide, proxyA := newTCPPair(t)
	proxyB, serverSide := newTCPPair(t)
	defer clientSide.Close()
	defer serverSide.Close()

	done := make(chan error, 1)
	go func() {
		done <- Proxy(context.Background(), proxyA, proxyB, 2*time.Second)
	}()

	serverErrCh := make(chan error, 1)
	go func() {
		// Read until client FIN arrives; only then send the response.
		req, err := io.ReadAll(serverSide)
		if err != nil {
			serverErrCh <- err
			return
		}
		if string(req) != "half-close-request" {
			serverErrCh <- errors.New("unexpected request: " + string(req))
			return
		}
		if _, err := serverSide.Write([]byte("half-close-response")); err != nil {
			serverErrCh <- err
			return
		}
		serverErrCh <- serverSide.Close()
	}()

	if _, err := clientSide.Write([]byte("half-close-request")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	if err := clientSide.CloseWrite(); err != nil {
		t.Fatalf("client CloseWrite: %v", err)
	}

	resp, err := io.ReadAll(clientSide)
	if err != nil {
		t.Fatalf("client ReadAll after CloseWrite: %v", err)
	}
	if string(resp) != "half-close-response" {
		t.Fatalf("got %q, want %q", string(resp), "half-close-response")
	}
	if err := <-serverErrCh; err != nil {
		t.Fatalf("server error: %v", err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Proxy returned error on clean half-close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Proxy did not exit after bidirectional EOF")
	}
}

func TestProxyIdleWatchdogNoSpuriousTimeoutUnderLoad(t *testing.T) {
	// Rapidly touch near the timeout boundary to verify the atomic watchdog
	// never triggers a spurious timeout while traffic is flowing.
	clientSide, proxyA := net.Pipe()
	proxyB, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	done := make(chan error, 1)
	go func() {
		done <- Proxy(context.Background(), proxyA, proxyB, 60*time.Millisecond)
	}()

	stopReader := make(chan struct{})
	go func() {
		defer close(stopReader)
		buf := make([]byte, 256)
		for {
			if _, err := serverSide.Read(buf); err != nil {
				return
			}
		}
	}()

	// Keep writing every 15ms for 210ms (> 3x idleTimeout).
	for i := 0; i < 14; i++ {
		if _, err := clientSide.Write([]byte("tick")); err != nil {
			t.Fatalf("write %d failed prematurely: %v", i, err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Stop writing and confirm ErrIdleTimeout fires cleanly afterward.
	select {
	case err := <-done:
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("expected ErrIdleTimeout after traffic stopped, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Proxy did not time out after traffic stopped")
	}
	<-stopReader
}

func TestProxyHalfCloseBoundedDrain(t *testing.T) {
	clientSide, proxyA := newTCPPair(t)
	proxyB, serverSide := newTCPPair(t)
	defer clientSide.Close()
	defer serverSide.Close()

	// idleTimeout = 150ms bounds the half-close drain timer to 150ms.
	done := make(chan error, 1)
	go func() {
		done <- Proxy(context.Background(), proxyA, proxyB, 150*time.Millisecond)
	}()

	// Client sends FIN while server stays completely silent (stalled peer).
	if err := clientSide.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Proxy hung indefinitely on stalled half-closed peer")
	}
}

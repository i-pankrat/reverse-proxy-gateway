package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"reverse-proxy-gateway/internal/gateway"
)

func main() {
	proxyAddr := flag.String("proxy-addr", envOrDefault("PROXY_ADDR", gateway.DefaultProxyAddr), "HTTP CONNECT proxy listen address")
	agentAddr := flag.String("agent-addr", envOrDefault("AGENT_ADDR", gateway.DefaultAgentAddr), "Agent TCP listen address")
	token := flag.String("token", envOrDefault("AUTH_TOKEN", ""), "Static authentication token for agent (required)")
	handshakeTimeout := flag.Duration("handshake-timeout", gateway.DefaultHandshakeTimeout, "Handshake and stream header timeout")
	idleTimeout := flag.Duration("idle-timeout", gateway.DefaultIdleTimeout, "Idle timeout for active proxy tunnels")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	srv, err := gateway.New(gateway.Config{
		ProxyAddr:        *proxyAddr,
		AgentAddr:        *agentAddr,
		AuthToken:        *token,
		HandshakeTimeout: *handshakeTimeout,
		IdleTimeout:      *idleTimeout,
		Logger:           logger,
	})
	if err != nil {
		logger.Error("failed to initialize gateway", "err", err)
		os.Exit(1)
	}

	if err := srv.Start(); err != nil {
		logger.Error("failed to start gateway", "err", err)
		os.Exit(1)
	}

	logger.Info("gateway started", "proxy_addr", srv.ProxyAddr(), "agent_addr", srv.AgentAddr())

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	<-sigCtx.Done()
	// Restore default signal behavior so a second Ctrl+C forces immediate exit.
	stopSignals()
	logger.Info("shutdown signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("gateway shutdown error", "err", err)
		os.Exit(1)
	}
	logger.Info("gateway stopped cleanly")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

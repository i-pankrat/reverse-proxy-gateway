package main

import (
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"reverse-proxy-gateway/pkg/agentsdk"
)

func main() {
	def := agentsdk.DefaultConfig()

	endpoint := flag.String("endpoint", envOrDefault("GATEWAY_ENDPOINT", "127.0.0.1:9000"), "Gateway agent TCP endpoint")
	token := flag.String("token", envOrDefault("AUTH_TOKEN", ""), "Static authentication token (required)")
	maxStreams := flag.Int("max-streams", def.MaxStreams, "Maximum concurrent proxied streams")
	dialTimeout := flag.Duration("dial-timeout", time.Duration(def.DialTimeoutMs)*time.Millisecond, "TCP dial timeout to target host")
	handshakeTimeout := flag.Duration("handshake-timeout", time.Duration(def.HandshakeTimeoutMs)*time.Millisecond, "Handshake and stream header timeout")
	idleTimeout := flag.Duration("idle-timeout", time.Duration(def.IdleTimeoutMs)*time.Millisecond, "Idle timeout for active proxy tunnels")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	agent := agentsdk.NewAgent(&agentsdk.Config{
		MaxStreams:         *maxStreams,
		DialTimeoutMs:      dialTimeout.Milliseconds(),
		HandshakeTimeoutMs: handshakeTimeout.Milliseconds(),
		IdleTimeoutMs:      idleTimeout.Milliseconds(),
	})

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		sig := <-sigCh
		// Restore default signal behavior so a second Ctrl+C forces immediate exit.
		signal.Stop(sigCh)
		logger.Info("shutdown signal received, stopping agent", "signal", sig.String())
		agent.Stop()
	}()

	logger.Info("starting agent", "endpoint", *endpoint, "max_streams", *maxStreams)
	if err := agent.Start(*token, *endpoint); err != nil {
		logger.Error("agent exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("agent stopped cleanly")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

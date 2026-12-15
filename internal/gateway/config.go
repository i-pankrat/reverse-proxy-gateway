package gateway

import (
	"errors"
	"log/slog"
	"strings"
	"time"
)

const (
	DefaultProxyAddr        = ":8080"
	DefaultAgentAddr        = ":9000"
	DefaultHandshakeTimeout = 10 * time.Second
	DefaultIdleTimeout      = 60 * time.Second
	DefaultMaxTunnels       = 1024
)

// Config defines gateway server parameters.
type Config struct {
	ProxyAddr        string
	AgentAddr        string
	AuthToken        string
	HandshakeTimeout time.Duration
	IdleTimeout      time.Duration
	MaxTunnels       int
	Logger           *slog.Logger
}

func (c *Config) normalize() error {
	if c.AuthToken == "" {
		return errors.New("gateway: auth token is required")
	}
	if strings.ContainsAny(c.AuthToken, "\r\n \t") {
		return errors.New("gateway: auth token must not contain whitespace or newlines")
	}
	if c.ProxyAddr == "" {
		c.ProxyAddr = DefaultProxyAddr
	}
	if c.AgentAddr == "" {
		c.AgentAddr = DefaultAgentAddr
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = DefaultHandshakeTimeout
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = DefaultIdleTimeout
	}
	if c.MaxTunnels <= 0 {
		c.MaxTunnels = DefaultMaxTunnels
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

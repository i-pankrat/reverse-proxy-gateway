package protocol

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestAuthAndConnectFramingNoOverread(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteAuthRequest(&buf, "secret-token-123"); err != nil {
		t.Fatalf("WriteAuthRequest: %v", err)
	}
	// Append raw payload right after the control frame to ensure ReadAuthRequest
	// does not consume bytes belonging to yamux/TLS.
	buf.WriteString("RAW_PAYLOAD")

	token, err := ReadAuthRequest(&buf)
	if err != nil {
		t.Fatalf("ReadAuthRequest: %v", err)
	}
	if token != "secret-token-123" {
		t.Fatalf("got token %q, want %q", token, "secret-token-123")
	}
	rest, err := io.ReadAll(&buf)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(rest) != "RAW_PAYLOAD" {
		t.Fatalf("remaining payload corrupted: got %q, want %q", string(rest), "RAW_PAYLOAD")
	}
}

func TestConnectRequestRoundtrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteConnectRequest(&buf, "example.com:443"); err != nil {
		t.Fatalf("WriteConnectRequest: %v", err)
	}
	addr, err := ReadConnectRequest(&buf)
	if err != nil {
		t.Fatalf("ReadConnectRequest: %v", err)
	}
	if addr != "example.com:443" {
		t.Fatalf("got %q, want %q", addr, "example.com:443")
	}
}

func TestStatusRoundtrip(t *testing.T) {
	var okBuf bytes.Buffer
	if err := WriteStatusOK(&okBuf); err != nil {
		t.Fatalf("WriteStatusOK: %v", err)
	}
	if err := ReadStatus(&okBuf); err != nil {
		t.Fatalf("ReadStatus(OK) unexpected error: %v", err)
	}

	var errBuf bytes.Buffer
	if err := WriteStatusErr(&errBuf, ErrCodeBusy, "limit\nreached"); err != nil {
		t.Fatalf("WriteStatusErr: %v", err)
	}
	err := ReadStatus(&errBuf)
	var protoErr *Error
	if !errors.As(err, &protoErr) {
		t.Fatalf("expected *protocol.Error, got %T (%v)", err, err)
	}
	if protoErr.Code != ErrCodeBusy {
		t.Fatalf("got code %q, want %q", protoErr.Code, ErrCodeBusy)
	}
	if protoErr.Message != "limit reached" {
		t.Fatalf("got msg %q, want %q", protoErr.Message, "limit reached")
	}
}

func TestValidationAndLineLimits(t *testing.T) {
	invalidAddrs := []string{
		"invalid-no-port",
		":443",
		"example.com:",
		"example.com:0",
		"example.com:65536",
		"example.com:-1",
		"example.com:+443",
		"example.com:https",
	}
	for _, addr := range invalidAddrs {
		if err := WriteConnectRequest(&bytes.Buffer{}, addr); !errors.Is(err, ErrInvalidAddr) {
			t.Fatalf("addr %q: expected ErrInvalidAddr, got %v", addr, err)
		}
	}
	for _, addr := range []string{"example.com:1", "example.com:443", "[::1]:65535"} {
		if err := ValidateTargetAddr(addr); err != nil {
			t.Fatalf("valid addr %q rejected: %v", addr, err)
		}
	}

	if err := WriteAuthRequest(&bytes.Buffer{}, "bad\ntoken"); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed, got %v", err)
	}

	tooLong := strings.NewReader(strings.Repeat("a", MaxLineBytes+10) + "\n")
	if _, err := ReadConnectRequest(tooLong); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("expected ErrLineTooLong, got %v", err)
	}

	// Ensure multi-byte UTF-8 error messages are truncated cleanly on rune boundaries.
	longUTF8 := "a" + strings.Repeat("Ж", 200) // 1 + 400 bytes -> byte 256 lands mid-rune
	sanitized := sanitizeMessage(longUTF8)
	if len(sanitized) > 256 || !utf8.ValidString(sanitized) {
		t.Fatalf("sanitizeMessage broke UTF-8: len=%d valid=%v", len(sanitized), utf8.ValidString(sanitized))
	}
}

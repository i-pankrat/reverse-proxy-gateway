package protocol

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
)

const (
	// MaxLineBytes bounds control frame line length to prevent unbounded reads.
	MaxLineBytes = 1024

	authPrefix = "AUTH "
	statusOK   = "OK"
	errPrefix  = "ERR "

	ErrCodeBusy   = "BUSY"
	ErrCodeDial   = "DIAL"
	ErrCodeInvalid = "INVALID"
	ErrCodeUnauth = "UNAUTHORIZED"
)

var (
	ErrLineTooLong = errors.New("protocol: line exceeds maximum length")
	ErrMalformed   = errors.New("protocol: malformed message")
	ErrInvalidAddr = errors.New("protocol: invalid host:port")
)

// Error represents a structured protocol error returned by the peer ("ERR <Code> [Message]").
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("protocol error (%s)", e.Code)
	}
	return fmt.Sprintf("protocol error (%s): %s", e.Code, e.Message)
}

// ValidateTargetAddr checks that addr is a non-empty host:port with a numeric port in 1..65535.
func ValidateTargetAddr(addr string) error {
	if addr == "" || strings.ContainsAny(addr, "\r\n \t") {
		return ErrInvalidAddr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || port == "" {
		return ErrInvalidAddr
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return ErrInvalidAddr
	}
	return nil
}

// WriteAuthRequest writes "AUTH <token>\n".
func WriteAuthRequest(w io.Writer, token string) error {
	if token == "" || strings.ContainsAny(token, "\r\n \t") {
		return fmt.Errorf("%w: invalid token", ErrMalformed)
	}
	_, err := io.WriteString(w, authPrefix+token+"\n")
	return err
}

// ReadAuthRequest reads "AUTH <token>\n" without over-reading past the newline.
func ReadAuthRequest(r io.Reader) (string, error) {
	line, err := readLine(r, MaxLineBytes)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(line, authPrefix) {
		return "", fmt.Errorf("%w: expected AUTH", ErrMalformed)
	}
	token := strings.TrimPrefix(line, authPrefix)
	if token == "" || strings.ContainsAny(token, " \t") {
		return "", fmt.Errorf("%w: invalid AUTH token", ErrMalformed)
	}
	return token, nil
}

// WriteStatusOK writes "OK\n".
func WriteStatusOK(w io.Writer) error {
	_, err := io.WriteString(w, statusOK+"\n")
	return err
}

// WriteStatusErr writes "ERR <code> [msg]\n".
func WriteStatusErr(w io.Writer, code, msg string) error {
	code = sanitizeToken(code)
	if code == "" {
		code = "UNKNOWN"
	}
	msg = sanitizeMessage(msg)
	if msg == "" {
		_, err := io.WriteString(w, errPrefix+code+"\n")
		return err
	}
	_, err := io.WriteString(w, errPrefix+code+" "+msg+"\n")
	return err
}

// ReadStatus reads "OK\n" (returning nil) or "ERR <code> [msg]\n" (returning *Error).
func ReadStatus(r io.Reader) error {
	line, err := readLine(r, MaxLineBytes)
	if err != nil {
		return err
	}
	if line == statusOK {
		return nil
	}
	if strings.HasPrefix(line, errPrefix) {
		rest := strings.TrimPrefix(line, errPrefix)
		code, msg, _ := strings.Cut(rest, " ")
		if code == "" {
			return fmt.Errorf("%w: missing error code", ErrMalformed)
		}
		return &Error{Code: code, Message: msg}
	}
	return fmt.Errorf("%w: unexpected status %q", ErrMalformed, line)
}

// WriteConnectRequest writes "<host:port>\n".
func WriteConnectRequest(w io.Writer, targetAddr string) error {
	if err := ValidateTargetAddr(targetAddr); err != nil {
		return err
	}
	_, err := io.WriteString(w, targetAddr+"\n")
	return err
}

// ReadConnectRequest reads and validates "<host:port>\n" without over-reading past the newline.
func ReadConnectRequest(r io.Reader) (string, error) {
	line, err := readLine(r, MaxLineBytes)
	if err != nil {
		return "", err
	}
	if err := ValidateTargetAddr(line); err != nil {
		return "", err
	}
	return line, nil
}

// readLine reads a single '\n'-terminated line one byte at a time so subsequent
// protocol bytes (e.g. yamux frames or TLS ClientHello) remain untouched in r.
func readLine(r io.Reader, maxBytes int) (string, error) {
	buf := make([]byte, 0, 64)
	var b [1]byte
	for {
		n, err := r.Read(b[:])
		if n > 0 {
			if b[0] == '\n' {
				if len(buf) > 0 && buf[len(buf)-1] == '\r' {
					buf = buf[:len(buf)-1]
				}
				return string(buf), nil
			}
			if len(buf) >= maxBytes {
				return "", ErrLineTooLong
			}
			buf = append(buf, b[0])
		}
		if err != nil {
			return "", err
		}
	}
}

func sanitizeToken(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, s)
}

func sanitizeMessage(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.TrimSpace(s)
	const maxMsg = 256
	if len(s) > maxMsg {
		end := 0
		for i := range s {
			if i > maxMsg {
				break
			}
			end = i
		}
		return s[:end]
	}
	return s
}

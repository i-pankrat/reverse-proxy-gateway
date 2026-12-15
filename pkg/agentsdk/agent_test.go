package agentsdk

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"reverse-proxy-gateway/internal/protocol"
)

func TestStopBeforeStartIsSafe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var accepted atomic.Bool
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted.Store(true)
			_ = c.Close()
		}
	}()

	agent := NewAgent(nil)
	agent.Stop()
	agent.Stop()

	if err := agent.Start("token", ln.Addr().String()); err != nil {
		t.Fatalf("Start after Stop returned error: %v", err)
	}
	if accepted.Load() {
		t.Fatal("Start dialed endpoint even though Stop() had already been called")
	}
}

func TestConcurrentStartAndStopNeverHangs(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			// Hold connection open without responding so Start blocks in auth unless cancelled.
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 64)
				_, _ = conn.Read(buf)
			}(c)
		}
	}()

	for i := 0; i < 20; i++ {
		agent := NewAgent(&Config{
			MaxStreams:         4,
			DialTimeoutMs:      1000,
			HandshakeTimeoutMs: 2000,
			IdleTimeoutMs:      2000,
		})
		errCh := make(chan error, 1)
		go func() {
			errCh <- agent.Start("token", ln.Addr().String())
		}()
		agent.Stop()

		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("iter %d: expected nil from Start on concurrent Stop, got %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("iter %d: Start did not exit after concurrent Stop", i)
		}
	}
}

func TestStartValidationErrors(t *testing.T) {
	agent := NewAgent(DefaultConfig())
	if err := agent.Start("", "127.0.0.1:9000"); err == nil {
		t.Fatal("expected error for empty token")
	}
	if err := agent.Start("token", ""); err == nil {
		t.Fatal("expected error for empty endpoint")
	}
}

func TestGomobileExportCompatibility(t *testing.T) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(fi fs.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatalf("ParseDir: %v", err)
	}

	pkg, ok := pkgs["agentsdk"]
	if !ok {
		t.Fatal("package agentsdk not found")
	}

	exportedTypes := map[string]bool{}
	for _, file := range pkg.Files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.TYPE {
				continue
			}
			for _, spec := range gen.Specs {
				ts := spec.(*ast.TypeSpec)
				if ts.Name.IsExported() {
					if ts.TypeParams != nil {
						t.Errorf("exported generic type %s is not supported by gomobile", ts.Name.Name)
					}
					exportedTypes[ts.Name.Name] = true
				}
			}
		}
	}

	allowedPrimitives := map[string]bool{
		"int": true, "int8": true, "int16": true, "int32": true, "int64": true,
		"float32": true, "float64": true,
		"string": true, "bool": true, "error": true,
	}

	var checkType func(expr ast.Expr, ctx string)
	checkType = func(expr ast.Expr, ctx string) {
		switch typ := expr.(type) {
		case *ast.Ident:
			if !allowedPrimitives[typ.Name] && !exportedTypes[typ.Name] {
				t.Errorf("%s uses unsupported type %q for gomobile bind", ctx, typ.Name)
			}
		case *ast.StarExpr:
			ident, ok := typ.X.(*ast.Ident)
			if !ok || !exportedTypes[ident.Name] {
				t.Errorf("%s uses unsupported pointer type for gomobile bind", ctx)
			}
		case *ast.ArrayType:
			// Only []byte is allowed in gomobile bind.
			ident, ok := typ.Elt.(*ast.Ident)
			if typ.Len != nil || !ok || ident.Name != "byte" {
				t.Errorf("%s uses unsupported slice/array type (only []byte allowed)", ctx)
			}
		case *ast.SelectorExpr:
			t.Errorf("%s uses external package type %s.%s (not allowed in gomobile API)", ctx, typ.X, typ.Sel.Name)
		case *ast.MapType, *ast.ChanType, *ast.FuncType, *ast.Ellipsis, *ast.InterfaceType:
			t.Errorf("%s uses unsupported Go type %T for gomobile bind", ctx, expr)
		default:
			t.Errorf("%s uses unexpected type %T for gomobile bind", ctx, expr)
		}
	}

	for _, file := range pkg.Files {
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				if d.Tok != token.TYPE {
					continue
				}
				for _, spec := range d.Specs {
					ts := spec.(*ast.TypeSpec)
					if !ts.Name.IsExported() {
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok {
						continue
					}
					for _, field := range st.Fields.List {
						for _, name := range field.Names {
							if name.IsExported() {
								checkType(field.Type, ts.Name.Name+"."+name.Name)
							}
						}
					}
				}
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Type.TypeParams != nil {
					t.Errorf("exported generic func %s is not supported by gomobile", d.Name.Name)
				}
				if d.Type.Params != nil {
					for _, param := range d.Type.Params.List {
						checkType(param.Type, d.Name.Name+" param")
					}
				}
				if d.Type.Results != nil {
					if len(d.Type.Results.List) > 2 {
						t.Errorf("exported func %s has >2 return values (unsupported by gomobile)", d.Name.Name)
					}
					for _, res := range d.Type.Results.List {
						checkType(res.Type, d.Name.Name+" result")
					}
				}
			}
		}
	}
}

func startMockGatewayForAgent(t *testing.T, expectedToken string) (string, <-chan *yamux.Session) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock gateway: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	sessCh := make(chan *yamux.Session, 2)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				tok, err := protocol.ReadAuthRequest(conn)
				if err != nil || tok != expectedToken {
					_ = protocol.WriteStatusErr(conn, protocol.ErrCodeUnauth, "invalid token")
					_ = conn.Close()
					return
				}
				if err := protocol.WriteStatusOK(conn); err != nil {
					_ = conn.Close()
					return
				}
				sess, err := yamux.Server(conn, newYamuxConfig())
				if err != nil {
					_ = conn.Close()
					return
				}
				sessCh <- sess
			}(c)
		}
	}()
	return ln.Addr().String(), sessCh
}

func TestAgentDoubleStartAndAuthFailure(t *testing.T) {
	endpoint, sessCh := startMockGatewayForAgent(t, "good-token")

	bad := NewAgent(&Config{HandshakeTimeoutMs: 1000})
	if err := bad.Start("wrong-token", endpoint); err == nil {
		t.Fatal("expected error on wrong token")
	}

	agent := NewAgent(&Config{MaxStreams: 2, HandshakeTimeoutMs: 1000})
	startDone := make(chan error, 1)
	go func() {
		startDone <- agent.Start("good-token", endpoint)
	}()

	var sess *yamux.Session
	select {
	case sess = <-sessCh:
		defer sess.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("mock gateway did not receive agent session")
	}

	if err := agent.Start("good-token", endpoint); err == nil {
		t.Fatal("expected error on second concurrent Start()")
	}

	agent.Stop()
	if err := <-startDone; err != nil {
		t.Fatalf("expected nil on graceful Stop, got %v", err)
	}
}

func TestAgentStreamLifecycleAndMidDialAbort(t *testing.T) {
	endpoint, sessCh := startMockGatewayForAgent(t, "secret")

	dialStarted := make(chan struct{}, 1)
	dialCanceled := make(chan struct{}, 1)
	allowNormalDial := make(chan struct{})

	agent := NewAgent(&Config{
		MaxStreams:         1,
		DialTimeoutMs:      10000,
		HandshakeTimeoutMs: 2000,
		IdleTimeoutMs:      10000,
	})
	agent.dialFn = func(ctx context.Context, network, addr string) (net.Conn, error) {
		switch addr {
		case "slow.example:443":
			dialStarted <- struct{}{}
			<-ctx.Done()
			dialCanceled <- struct{}{}
			return nil, ctx.Err()
		case "fail.example:443":
			return nil, errors.New("connection refused")
		default:
			<-allowNormalDial
			c1, c2 := net.Pipe()
			go func() {
				defer c2.Close()
				_, _ = io.Copy(c2, c2)
			}()
			return c1, nil
		}
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- agent.Start("secret", endpoint)
	}()
	defer agent.Stop()

	var sess *yamux.Session
	select {
	case sess = <-sessCh:
		defer sess.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for mock gateway session")
	}

	// 1. Invalid target returns ERR INVALID.
	stInvalid, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	_, _ = io.WriteString(stInvalid, "bad-no-port\n")
	err = protocol.ReadStatus(stInvalid)
	_ = stInvalid.Close()
	var protoErr *protocol.Error
	if !errors.As(err, &protoErr) || protoErr.Code != protocol.ErrCodeInvalid {
		t.Fatalf("expected ERR INVALID, got %v", err)
	}

	// 2. Dial failure returns ERR DIAL and releases semaphore.
	stFail, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := protocol.WriteConnectRequest(stFail, "fail.example:443"); err != nil {
		t.Fatalf("WriteConnectRequest: %v", err)
	}
	err = protocol.ReadStatus(stFail)
	_ = stFail.Close()
	if !errors.As(err, &protoErr) || protoErr.Code != protocol.ErrCodeDial {
		t.Fatalf("expected ERR DIAL, got %v", err)
	}

	// 3. Gateway aborts stream mid-dial: agent cancels DialContext immediately and frees MaxStreams=1.
	stAbort, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := protocol.WriteConnectRequest(stAbort, "slow.example:443"); err != nil {
		t.Fatalf("WriteConnectRequest: %v", err)
	}
	select {
	case <-dialStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("agent did not start dialing slow.example:443")
	}
	_ = stAbort.SetDeadline(time.Unix(1, 0))
	_ = stAbort.Close()

	select {
	case <-dialCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("agent did not cancel DialContext when gateway closed stream")
	}

	// 4. Verify semaphore slot was freed and concurrency limit ERR BUSY works.
	close(allowNormalDial)
	var stOK *yamux.Stream
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, err := sess.OpenStream()
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		_ = protocol.WriteConnectRequest(st, "echo.example:443")
		if err := protocol.ReadStatus(st); err == nil {
			stOK = st
			break
		}
		_ = st.Close()
		time.Sleep(15 * time.Millisecond)
	}
	if stOK == nil {
		t.Fatal("agent semaphore slot was not freed after aborted dial")
	}
	defer stOK.Close()

	stBusy, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream busy: %v", err)
	}
	_ = protocol.WriteConnectRequest(stBusy, "echo.example:443")
	err = protocol.ReadStatus(stBusy)
	_ = stBusy.Close()
	if !errors.As(err, &protoErr) || protoErr.Code != protocol.ErrCodeBusy {
		t.Fatalf("expected ERR BUSY, got %v", err)
	}

	if _, err := io.WriteString(stOK, "ping"); err != nil {
		t.Fatalf("write echo: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(stOK, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("read echo: got %q err=%v", string(buf), err)
	}

	agent.Stop()
	if err := <-startDone; err != nil {
		t.Fatalf("Start returned error on Stop: %v", err)
	}
}

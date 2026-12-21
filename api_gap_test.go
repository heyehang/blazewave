//go:build !js

package blazewave

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2/core/pool"
	"github.com/heyehang/blazewave/v2/core/timer"
)

func TestMetadataCRUD(t *testing.T) {
	meta := NewMetadata()
	meta.Set("session", "abc")
	if got, ok := meta.Get("session"); !ok || got != "abc" {
		t.Fatalf("Get = %q %v", got, ok)
	}
	if !meta.Has("session") || meta.Count() != 1 {
		t.Fatalf("Has/Count = %v %d", meta.Has("session"), meta.Count())
	}
	meta.Delete("session")
	if meta.Has("session") || meta.Count() != 0 {
		t.Fatal("Delete left the key")
	}
	meta.Set("a", "1")
	meta.Clear()
	if meta.Count() != 0 {
		t.Fatal("Clear left entries")
	}
}

func TestErrorHelpers(t *testing.T) {
	if !IsConnClosed(ErrConnectionClosed) {
		t.Fatal("IsConnClosed missed ErrConnectionClosed")
	}
	if !IsBrokenPipe(ErrBrokenPipe) || !IsBrokenPipe(ErrWriteBrokenPipe) {
		t.Fatal("IsBrokenPipe missed pipe errors")
	}
	if !IsReadClosed(ErrReadTimeout) || !IsWriteClosed(ErrWriteCancelled) {
		t.Fatal("read/write closed helpers missed timeout errors")
	}
	if !IsConnectionError(ErrNetworkClosed) || !IsConnectionError(errors.New("use of closed network connection")) {
		t.Fatal("IsConnectionError missed closed network")
	}
	if IsConnectionError(nil) {
		t.Fatal("nil should not be a connection error")
	}
	if !IsNetworkError(syscall.EPIPE) {
		t.Fatal("IsNetworkError missed EPIPE")
	}
	if !IsReadError(ErrReadLimitExceeded) || !IsReadError(errors.New("read on closed network connection")) {
		t.Fatal("IsReadError missed read failures")
	}
	if !IsWriteError(ErrWriteTimeout) || !IsWriteError(errors.New("write on closed network connection")) {
		t.Fatal("IsWriteError missed write failures")
	}
	if WrapConnectionError(nil, "write") != nil {
		t.Fatal("nil wrap should stay nil")
	}
	if !errors.Is(WrapConnectionError(net.ErrClosed, "write"), ErrNetworkClosed) {
		t.Fatal("closed wrap should become ErrNetworkClosed")
	}
	if !errors.Is(WrapConnectionError(errors.New("broken pipe"), "write"), ErrBrokenPipe) {
		t.Fatal("broken pipe wrap failed")
	}
	if WrapProtocolError(nil, "read") != nil {
		t.Fatal("nil protocol wrap should stay nil")
	}
	if !errors.Is(WrapProtocolError(ErrInvalidFrame, "read"), ErrInvalidFrame) {
		t.Fatal("protocol wrap lost the cause")
	}
	if !errors.Is(WrapInvalidHandshake("bad %s", "key"), ErrInvalidHandshake) {
		t.Fatal("handshake wrap failed")
	}
	if WrapConfigurationError(nil, "accept") != nil {
		t.Fatal("nil config wrap should stay nil")
	}
	if !IsConfigurationError(WrapConfigurationError(ErrConfiguration, "accept")) {
		t.Fatal("IsConfigurationError missed wrapped config error")
	}
	if !IsProtocolError(ErrInvalidOpcode) {
		t.Fatal("IsProtocolError missed invalid opcode")
	}
	if !IsNetworkClosed(io.EOF) || IsNetworkClosed(nil) {
		t.Fatal("IsNetworkClosed EOF/nil mismatch")
	}
}

func TestClientDialAndServerOptions(t *testing.T) {
	server := NewServer(
		WithServerSubprotocols([]string{"pulse"}),
		WithServerInsecureSkipVerify(true),
		WithServerCompressionMode(CompressionDisabled),
		WithServerCompressionThreshold(128),
		WithServerOriginPatterns([]string{"*"}),
		WithServerHeartbeatInterval(0),
		WithServerHeartbeatTimeout(0),
	)
	server.OnBinaryMessage(func(ctx context.Context, conn *Conn, payload []byte) error {
		return conn.Write(ctx, MessageBinary, payload)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := server.Accept(w, r)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		<-hold
		conn.CloseNow()
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() {
		close(hold)
		_ = httpServer.Close()
	})

	client := NewClient(
		WithClientHTTPClient(http.DefaultClient),
		WithClientHTTPHeader(http.Header{"X-Test": []string{"1"}}),
		WithClientHost(ln.Addr().String()),
		WithClientSubprotocols([]string{"pulse"}),
		WithClientCompressionMode(CompressionDisabled),
		WithClientCompressionThreshold(128),
		WithClientHeartbeatInterval(0),
		WithClientHeartbeatTimeout(0),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := client.Dial(ctx, "ws://"+ln.Addr().String()+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	_ = conn.RemoteAddr()
	_ = conn.LocalAddr()
	if err := conn.Write(ctx, MessageBinary, []byte("client-dial")); err != nil {
		t.Fatal(err)
	}
	_, got, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "client-dial" {
		t.Fatalf("echo = %q", got)
	}
}

func TestAcceptWithPoolsAndAddrs(t *testing.T) {
	ring := pool.NewRingPool()
	server := NewServer(
		WithServerReaderPool(ring.Reader(0)),
		WithServerWriterPool(ring.Writer(0)),
		WithServerHeartbeatTimer(ring.Timer(0)),
	)
	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := server.AcceptWithPools(w, r, &DynamicPools{
			ReaderPool:     ring.Reader(1),
			WriterPool:     ring.Writer(1),
			HeartbeatTimer: ring.Timer(1),
		})
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		accepted <- conn
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })

	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}
	t.Cleanup(func() { serverConn.CloseNow() })
	if serverConn.RemoteAddr() == nil || serverConn.LocalAddr() == nil {
		t.Fatal("server addresses are empty")
	}
	if err := serverConn.WriteControl(ctx, opPing, []byte("ping")); err != nil {
		t.Fatal(err)
	}
}

func TestWriteFrameErrorPaths(t *testing.T) {
	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		accepted <- conn
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })

	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}
	t.Cleanup(func() { serverConn.CloseNow() })

	if err := client.WriteFrame(ctx, []byte{0x82, 0x00}); err == nil {
		t.Fatal("client WriteFrame should fail")
	}
	if err := serverConn.WriteFrames(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := serverConn.WriteFrameBatch(ctx, MessageBinary, nil); err != nil {
		t.Fatal(err)
	}
	if err := serverConn.WriteParts(ctx, MessageBinary, []byte("part")); err != nil {
		t.Fatal(err)
	}
	_, got, err := client.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "part" {
		t.Fatalf("payload = %q", got)
	}

	serverConn.CloseNow()
	if err := serverConn.WriteFrame(ctx, AppendServerFrame(nil, MessageBinary, []byte("x"))); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed WriteFrame = %v", err)
	}
	if err := serverConn.WriteFrames(ctx, [][]byte{AppendServerFrame(nil, MessageBinary, []byte("x")), AppendServerFrame(nil, MessageBinary, []byte("y"))}); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed WriteFrames = %v", err)
	}
	if err := serverConn.WriteParts(ctx, MessageBinary, []byte("x")); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed WriteParts = %v", err)
	}
}

func TestNetConnAddrs(t *testing.T) {
	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		accepted <- conn
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })
	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}
	t.Cleanup(func() { serverConn.CloseNow() })
	go func() {
		for {
			if _, _, err := serverConn.Read(ctx); err != nil {
				return
			}
		}
	}()

	nc := NetConn(ctx, client, MessageBinary)
	if nc.RemoteAddr().Network() != "websocket" || nc.LocalAddr().String() == "" {
		t.Fatalf("netconn addrs = %v %v", nc.RemoteAddr(), nc.LocalAddr())
	}
	_ = nc.Close()
}

func TestClientPoolOptions(t *testing.T) {
	ring := pool.NewRingPool()
	hb := timer.NewTimer(50)
	t.Cleanup(hb.Stop)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		<-hold
		conn.CloseNow()
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() {
		close(hold)
		_ = httpServer.Close()
	})

	client := NewClient(
		WithClientReaderPool(ring.Reader(0)),
		WithClientWriterPool(ring.Writer(0)),
		WithClientHeartbeatTimer(hb),
		WithClientHeartbeatInterval(0),
		WithClientHeartbeatTimeout(0),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := client.Dial(ctx, "ws://"+ln.Addr().String()+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	if err := conn.Write(ctx, MessageBinary, []byte("pooled-client")); err != nil {
		t.Fatal(err)
	}
}

func TestHandlerErrorCallsOnError(t *testing.T) {
	server := NewServer(WithServerHeartbeatInterval(0), WithServerHeartbeatTimeout(0))
	got := make(chan error, 1)
	server.OnBinaryMessage(func(ctx context.Context, conn *Conn, payload []byte) error {
		return errors.New("handler failed")
	})
	server.OnError(func(ctx context.Context, conn *Conn, err error) error {
		got <- err
		return nil
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := server.Accept(w, r)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		<-hold
		conn.CloseNow()
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() {
		close(hold)
		_ = httpServer.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	if err := conn.Write(ctx, MessageBinary, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if err == nil || err.Error() != "handler failed" {
			t.Fatalf("OnError = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("OnError was not called")
	}
}

func TestFrameBufPoolAndHelpers(t *testing.T) {
	if defaultFrameBufs.acquire(0) != nil {
		t.Fatal("zero acquire should return nil")
	}
	buf := defaultFrameBufs.acquire(2048)
	if len(buf) != 2048 {
		t.Fatalf("acquire len = %d", len(buf))
	}
	defaultFrameBufs.release(buf)
	if defaultFrameBufs.idle(frameBufClass(2048)) < 1 {
		t.Fatal("released buffer was not kept")
	}
	defaultFrameBufs.release([]byte{1, 2, 3})
	if frameBufClass(1) != 0 || frameBufClassSize(0) != minFrameBufClass {
		t.Fatal("frame buffer class helpers drifted")
	}

	var n noCopy
	n.Lock()

	closed := &atomic.Bool{}
	rwc := &safeRWC{rwc: nopRWC{}, closed: closed}
	readBuf := make([]byte, 4)
	if _, err := rwc.Read(readBuf); err != nil {
		t.Fatal(err)
	}
	if _, err := rwc.Write([]byte("abcd")); err != nil {
		t.Fatal(err)
	}
	closed.Store(true)
	if _, err := rwc.Read(readBuf); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed read = %v", err)
	}
	if _, err := rwc.Write([]byte("abcd")); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed write = %v", err)
	}
	if err := rwc.SetWriteDeadline(time.Now()); !errors.Is(err, ErrNetworkClosed) {
		t.Fatalf("closed deadline = %v", err)
	}
	_ = rwc.Close()

	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		accepted <- conn
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })
	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}
	t.Cleanup(func() { serverConn.CloseNow() })
	_ = serverConn.GetBwBuf()
	_ = NewConnConfig(nil, false, nil, nil, nil, nil, nil, nil)
	serverConn.writeError(StatusInternalError, errors.New("write failed"))
}

type nopRWC struct{}

func (nopRWC) Read(p []byte) (int, error)  { return len(p), nil }
func (nopRWC) Write(p []byte) (int, error) { return len(p), nil }
func (nopRWC) Close() error                { return nil }

//go:build !js

package blazewave

import (
	"context"
	"io"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heyehang/blazewave/v2/core/pool"
	"github.com/heyehang/blazewave/v2/core/timer"
	"github.com/heyehang/blazewave/v2/internal/bufio"
)

// MessageType represents the type of a WebSocket message.
// See https://tools.ietf.org/html/rfc6455#section-5.6
type MessageType int

// MessageType constants.
const (
	// MessageText is for UTF-8 encoded text messages like JSON.
	MessageText MessageType = iota + 1
	// MessageBinary is for binary messages like protobufs.
	MessageBinary
)

// Conn represents a WebSocket connection.
// All methods may be called concurrently except for Reader and Read.
//
// You must always read from the connection. Otherwise control
// frames will not be handled. See Reader and CloseRead.
//
// Be sure to call Close on the connection when you
// are finished with it to release associated resources.
//
// On any error from any method, the connection is closed
// with an appropriate reason.
//
// This applies to context expirations as well unfortunately.
// See https://github.com/nhooyr/websocket/issues/242#issuecomment-633182220
type Conn struct {
	noCopy noCopy

	subprotocol    string
	rwc            io.ReadWriteCloser
	client         bool
	copts          *compressionOptions
	flateThreshold int

	brPool pool.BufferPool
	br     *bufio.Reader
	brBuf  *pool.Buffer

	bwPool pool.BufferPool
	bw     *bufio.Writer
	bwBuf  *pool.Buffer
	// bwMu guards bwBuf against close returning it to the pool mid-write.
	// bwLazy server connections borrow bwBuf only for the duration of a
	// buffered write; plain data frames bypass bw entirely.
	bwMu   sync.Mutex
	bwBusy bool
	bwLazy bool

	// Read state.
	readMu         *mu
	readHeaderBuf  [8]byte
	readControlBuf [maxControlPayload]byte
	msgReader      *msgReader

	// Read cancellation. The AfterFunc on readArmCtx stays registered across
	// reads that reuse the same ctx; readActive gates whether it closes.
	readArmMu   sync.Mutex
	readArmCtx  context.Context
	readArmStop func() bool
	readActive  int

	// Write state.
	msgWriter    *msgWriter
	writeFrameMu *mu
	// plainMu serializes every write. It is a channel lock so control frames
	// and ctx-bound writes stop waiting when their ctx ends instead of
	// queueing behind a write stuck on a slow peer.
	plainMu        *mu
	writeBuf       []byte
	writeHeaderBuf [8]byte
	writeHeader    header

	// Close handshake state.
	closeStateMu     sync.RWMutex
	closeReceivedErr error
	closeSentErr     error

	// CloseRead state.
	closeReadMu   sync.Mutex
	closeReadCtx  context.Context
	closeReadDone chan struct{}

	closeMu    sync.Mutex // Protects following.
	closed     chan struct{}
	closeOnce  sync.Once
	closedFlag *atomic.Bool

	pingCounter   *atomic.Int64
	activePingsMu sync.Mutex
	activePings   map[string]chan<- struct{}

	// Event-driven capabilities
	event          *Event
	eventReadOwned atomic.Bool
	eventReadBuf   []byte

	localAddr  net.Addr
	remoteAddr net.Addr

	// Heartbeat detection
	heartbeatMu        sync.Mutex
	heartbeatTimer     timer.TimerPool
	heartbeatTimerData *timer.TimerData
	heartbeatConfig    struct {
		interval time.Duration
		timeout  time.Duration
	}
	lastPongTime        *atomic.Int64 // Unix timestamp of last pong received
	heartbeatFailed     *atomic.Bool  // Whether heartbeat has failed
	heartbeatTimerOwned bool          // Whether this connection owns the timer (created locally)
	heartbeatPingAt     int64         // UnixNano of the last heartbeat ping, guarded by heartbeatMu
	heartbeatPending    bool          // last heartbeat ping not yet answered, guarded by heartbeatMu

	Metadata *Metadata
}

type connConfig struct {
	subprotocol    string
	rwc            io.ReadWriteCloser
	client         bool
	copts          *compressionOptions
	flateThreshold int

	event *Event

	brPool pool.BufferPool
	br     *bufio.Reader
	brBuf  *pool.Buffer

	bwPool pool.BufferPool
	bw     *bufio.Writer
	bwBuf  *pool.Buffer

	localAddr  net.Addr
	remoteAddr net.Addr

	// Heartbeat configuration
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	heartbeatTimer    timer.TimerPool

	init func(*Conn)
}

type safeRWC struct {
	rwc    io.ReadWriteCloser
	closed *atomic.Bool
}

func (s *safeRWC) Read(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, ErrNetworkClosed
	}
	n, err := s.rwc.Read(p)
	if err == nil && s.closed.Load() {
		return 0, ErrNetworkClosed
	}
	return n, err
}

func (s *safeRWC) Write(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, ErrNetworkClosed
	}
	n, err := s.rwc.Write(p)
	if err == nil && s.closed.Load() {
		return 0, ErrNetworkClosed
	}
	return n, err
}

func (s *safeRWC) Close() error {
	s.closed.Store(true)
	return s.rwc.Close()
}

func (s *safeRWC) SetWriteDeadline(t time.Time) error {
	if s.closed.Load() {
		return ErrNetworkClosed
	}
	d, ok := s.rwc.(interface{ SetWriteDeadline(time.Time) error })
	if !ok {
		return nil
	}
	return d.SetWriteDeadline(t)
}

func newConn(cfg connConfig) *Conn {
	var (
		closedFlag      = &atomic.Bool{}
		lastPongTime    = &atomic.Int64{}
		heartbeatFailed = &atomic.Bool{}
		pingCounter     = &atomic.Int64{}
	)
	c := &Conn{
		subprotocol:    cfg.subprotocol,
		rwc:            &safeRWC{rwc: cfg.rwc, closed: closedFlag},
		client:         cfg.client,
		copts:          cfg.copts,
		flateThreshold: cfg.flateThreshold,

		brPool: cfg.brPool,
		br:     cfg.br,
		brBuf:  cfg.brBuf,

		bwPool: cfg.bwPool,
		bw:     cfg.bw,
		bwBuf:  cfg.bwBuf,

		closed:      make(chan struct{}),
		activePings: make(map[string]chan<- struct{}),

		event: cfg.event,

		localAddr:  cfg.localAddr,
		remoteAddr: cfg.remoteAddr,

		heartbeatConfig: struct {
			interval time.Duration
			timeout  time.Duration
		}{
			interval: cfg.heartbeatInterval,
			timeout:  cfg.heartbeatTimeout,
		},
		heartbeatTimer:  cfg.heartbeatTimer,
		closedFlag:      closedFlag,
		lastPongTime:    lastPongTime,
		heartbeatFailed: heartbeatFailed,
		pingCounter:     pingCounter,

		Metadata: NewMetadata(),
	}

	c.readMu = newMu(c)
	c.writeFrameMu = newMu(c)
	c.plainMu = newMu(c)

	c.msgReader = newMsgReader(c)

	c.msgWriter = newMsgWriter(c)
	if c.client {
		c.writeBuf = extractBufioWriterBuf(c.bw, c.rwc)
	}
	c.bwLazy = !c.client && c.bwPool != nil && c.bwBuf == nil

	if c.flate() && c.flateThreshold == 0 {
		c.flateThreshold = 128
		if !c.msgWriter.flateContextTakeover() {
			c.flateThreshold = 512
		}
	}

	runtime.SetFinalizer(c, func(c *Conn) {
		c.close()
	})

	// Server connections with an event dispatcher own the read side.
	// Callers use handlers instead of Reader or Read.
	if c.event != nil && !c.client {
		c.eventReadOwned.Store(true)
	}

	if cfg.init != nil {
		cfg.init(c)
	}

	go c.startReadLoop()

	c.initHeartbeat()

	// If Event is set, trigger connect event
	if c.event != nil {
		ctx := context.Background()
		_ = c.event.handleConnect(ctx, c)
	}

	return c
}

// ReadOwnedByEventLoop reports whether the server event loop is the only reader.
func (c *Conn) ReadOwnedByEventLoop() bool {
	return c.eventReadOwned.Load()
}

func (c *Conn) startReadLoop() {
	if !c.eventReadOwned.Load() {
		return
	}
	for {
		typ, r, err := c.readOwned(context.Background(), true)
		if err != nil {
			c.close()
			return
		}
		payload, err := c.consumeEventPayload(r)
		if err != nil {
			c.close()
			return
		}
		if err := c.event.handleMessage(context.Background(), c, typ, payload); err != nil {
			_ = c.event.handleError(context.Background(), c, err)
			c.close()
			return
		}
	}
}

// consumeEventPayload reads one message into a buffer reused by the next
// message. The returned slice is valid only until handleMessage returns.
func (c *Conn) consumeEventPayload(r io.Reader) ([]byte, error) {
	buf := c.eventReadBuf[:0]
	var tmp [4096]byte
	for {
		n, err := r.Read(tmp[:])
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if err == io.EOF {
			c.eventReadBuf = buf
			return buf, nil
		}
		if err != nil {
			c.eventReadBuf = buf
			return nil, err
		}
	}
}

// Subprotocol returns the negotiated subprotocol.
// An empty string means the default protocol.
func (c *Conn) Subprotocol() string {
	return c.subprotocol
}

// SetWriteDeadline sets the write deadline on the underlying connection.
// A zero time clears the deadline. Connections that do not support deadlines
// ignore the call.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	if d, ok := c.rwc.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	return nil
}

// RemoteAddr returns the remote network address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *Conn) close() error {
	var err error
	c.closeOnce.Do(func() {
		c.closeMu.Lock()
		defer c.closeMu.Unlock()

		// Set closed flag first to ensure all I/O operations return net.ErrClosed
		if c.closedFlag != nil {
			c.closedFlag.Store(true)
		}

		runtime.SetFinalizer(c, nil)
		close(c.closed)
		c.releaseReadArm()

		c.stopHeartbeat()

		// If Event is set, trigger disconnect event
		if c.event != nil {
			ctx := context.Background()
			_ = c.event.handleDisconnect(ctx, c)
		}

		if c.brPool != nil && c.brBuf != nil {
			c.brPool.Put(c.brBuf)
			c.brPool = nil
			c.brBuf = nil
		}

		c.bwMu.Lock()
		if !c.bwBusy {
			c.putWriteBufLocked()
		}
		c.bwMu.Unlock()

		// With the close of rwc, these become safe to close.
		err = c.rwc.Close()
		c.msgWriter.close()
		c.msgReader.close()
	})
	return err
}

// armTimeout closes the connection if ctx ends before the returned disarm
// runs. context.AfterFunc keeps no goroutine parked per connection; a
// context with no Done channel costs nothing.
func (c *Conn) armTimeout(ctx context.Context) (func(), error) {
	select {
	case <-c.closed:
		return nil, ErrNetworkClosed
	default:
	}
	if ctx.Done() == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = c.close() })
	return func() { stop() }, nil
}

// beginWriteBuf marks bw in use for one writeFrame and borrows its buffer
// on lazy connections. The caller holds plainMu.
func (c *Conn) beginWriteBuf() error {
	c.bwMu.Lock()
	defer c.bwMu.Unlock()
	if c.closedFlag.Load() {
		return ErrNetworkClosed
	}
	c.bwBusy = true
	if c.bwLazy && c.bwBuf == nil {
		c.bwBuf = c.bwPool.Get()
		c.bw.SetBuffer(c.bwBuf.Bytes())
	}
	return nil
}

// endWriteBuf returns a lazy buffer once it is flushed, and any buffer whose
// release close deferred while this write held it.
func (c *Conn) endWriteBuf() {
	c.bwMu.Lock()
	defer c.bwMu.Unlock()
	c.bwBusy = false
	if c.closedFlag.Load() || (c.bwLazy && c.bw.Buffered() == 0) {
		c.putWriteBufLocked()
	}
}

func (c *Conn) putWriteBufLocked() {
	if c.bwPool == nil || c.bwBuf == nil {
		return
	}
	c.bw.SetBuffer(nil)
	c.bwPool.Put(c.bwBuf)
	c.bwBuf = nil
}

// armRead is armTimeout for the serialized read path. Registering an
// AfterFunc takes the parent context's lock, so many connections reading
// with one shared ctx would contend on every frame. Instead the registration
// is kept while reads reuse the same ctx, and the callback only closes the
// connection when a read is in progress, so cancelling ctx after Read
// returns still leaves the connection open.
func (c *Conn) armRead(ctx context.Context) (func(), error) {
	select {
	case <-c.closed:
		return nil, ErrNetworkClosed
	default:
	}
	if ctx.Done() == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// readActive and readArmCtx change together under readArmMu, so a stale
	// ctx's callback, which runs asynchronously, either sees no active read
	// or sees that the ctx has been replaced.
	c.readArmMu.Lock()
	c.readActive++
	if c.readArmCtx != ctx {
		if c.readArmStop != nil {
			c.readArmStop()
		}
		c.readArmCtx = ctx
		c.readArmStop = context.AfterFunc(ctx, func() { c.readCtxDone(ctx) })
	}
	c.readArmMu.Unlock()
	return c.endRead, nil
}

func (c *Conn) endRead() {
	c.readArmMu.Lock()
	c.readActive--
	c.readArmMu.Unlock()
}

func (c *Conn) readCtxDone(ctx context.Context) {
	c.readArmMu.Lock()
	current := c.readArmCtx == ctx
	closeNow := current && c.readActive > 0
	if current {
		c.readArmCtx, c.readArmStop = nil, nil
	}
	c.readArmMu.Unlock()
	if closeNow {
		_ = c.close()
	}
}

func (c *Conn) releaseReadArm() {
	c.readArmMu.Lock()
	stop := c.readArmStop
	c.readArmCtx, c.readArmStop = nil, nil
	c.readArmMu.Unlock()
	if stop != nil {
		stop()
	}
}

// Ping sends a ping to the peer and waits for a pong.
// Use this to measure latency or ensure the peer is responsive.
// Ping must be called concurrently with Reader as it does
// not read from the connection but instead waits for a Reader call
// to read the pong.
//
// TCP Keepalives should suffice for most use cases.
func (c *Conn) Ping(ctx context.Context) error {
	p := c.pingCounter.Add(1)

	err := c.ping(ctx, strconv.FormatInt(p, 10))
	if err != nil {
		return WrapConnectionError(err, "ping")
	}
	return nil
}

func (c *Conn) ping(ctx context.Context, p string) error {
	pong := make(chan struct{}, 1)

	c.activePingsMu.Lock()
	c.activePings[p] = pong
	c.activePingsMu.Unlock()

	defer func() {
		c.activePingsMu.Lock()
		delete(c.activePings, p)
		c.activePingsMu.Unlock()
	}()

	err := c.writeControl(ctx, opPing, []byte(p))
	if err != nil {
		return err
	}

	select {
	case <-c.closed:
		return ErrNetworkClosed
	case <-ctx.Done():
		return WrapConnectionError(ctx.Err(), "wait for pong")
	case <-pong:
		return nil
	}
}

type mu struct {
	c  *Conn
	ch chan struct{}
}

func newMu(c *Conn) *mu {
	return &mu{
		c:  c,
		ch: make(chan struct{}, 1),
	}
}

func (m *mu) forceLock() {
	m.ch <- struct{}{}
}

func (m *mu) tryLock() bool {
	select {
	case m.ch <- struct{}{}:
		return true
	default:
		return false
	}
}

func (m *mu) lock(ctx context.Context) error {
	select {
	case <-m.c.closed:
		return ErrNetworkClosed
	case <-ctx.Done():
		return WrapConnectionError(ctx.Err(), "acquire lock")
	case m.ch <- struct{}{}:
		// To make sure the connection is certainly alive.
		// As it's possible the send on m.ch was selected
		// over the receive on closed.
		select {
		case <-m.c.closed:
			// Make sure to release.
			m.unlock()
			return ErrNetworkClosed
		default:
		}
		return nil
	}
}

func (m *mu) unlock() {
	select {
	case <-m.ch:
	default:
	}
}

type noCopy struct{}

func (*noCopy) Lock() {}

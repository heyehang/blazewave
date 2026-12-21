//go:build !js

package blazewave

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/heyehang/blazewave/v2/core/pool"
	"github.com/heyehang/blazewave/v2/internal/bufio"
	"github.com/heyehang/blazewave/v2/internal/errd"
	"github.com/heyehang/blazewave/v2/internal/util"
)

// Reader reads from the connection until there is a WebSocket
// data message to be read. It will handle ping, pong and close frames as appropriate.
//
// It returns the type of the message and an io.Reader to read it.
// The passed context will also bound the reader.
// Ensure you read to EOF otherwise the connection will hang.
//
// Call CloseRead if you do not expect any data messages from the peer.
//
// Only one Reader may be open at a time.
//
// If you need a separate timeout on the Reader call and the Read itself,
// use time.AfterFunc to cancel the context passed in.
// See https://github.com/nhooyr/websocket/issues/87#issue-451703332
// Most users should not need this.
func (c *Conn) Reader(ctx context.Context) (MessageType, io.Reader, error) {
	return c.readOwned(ctx, false)
}

// readOwned reads the next data message. owner is true only for the server
// event loop, which is the sole reader once eventReadOwned is set.
func (c *Conn) readOwned(ctx context.Context, owner bool) (MessageType, io.Reader, error) {
	if c.closedFlag.Load() {
		return 0, nil, ErrNetworkClosed
	}
	if c.eventReadOwned.Load() && !owner {
		return 0, nil, ErrEventLoopOwnsRead
	}
	mt, r, err := c.reader(ctx)
	if IsNetworkClosed(err) {
		return 0, nil, ErrNetworkClosed
	}
	return mt, r, err
}

// Read reads a message from the connection.
// It returns the type of the message and the payload.
//
// The maximum message size is 32768 bytes.
// See SetReadLimit to change this.
func (c *Conn) Read(ctx context.Context) (MessageType, []byte, error) {
	if c.closedFlag.Load() {
		return 0, nil, ErrNetworkClosed
	}
	typ, r, err := c.Reader(ctx)
	if err != nil && IsNetworkClosed(err) {
		return 0, nil, ErrNetworkClosed
	}
	if err != nil {
		return 0, nil, err
	}

	b, err := io.ReadAll(r)
	if err != nil && IsNetworkClosed(err) {
		return 0, nil, ErrNetworkClosed
	}
	if err != nil {
		return 0, nil, err
	}

	return typ, b, err
}

// CloseRead starts a goroutine to read from the connection until it is closed
// or a data message is received.
//
// Once CloseRead is called you cannot read any messages from the connection.
// The returned context will be cancelled when the connection is closed.
//
// If a data message is received, the connection will be closed with StatusPolicyViolation.
//
// Call CloseRead when you do not expect to read any more messages.
// Since it actively reads from the connection, it will ensure that ping, pong and close
// frames are responded to. This means c.Ping and c.Close will still work as expected.
//
// This function is idempotent.
func (c *Conn) CloseRead(ctx context.Context) context.Context {
	if c.eventReadOwned.Load() {
		return c.closeReadWhenEventLoopOwns(ctx)
	}
	c.closeReadMu.Lock()
	ctx2 := c.closeReadCtx
	if ctx2 != nil {
		c.closeReadMu.Unlock()
		return ctx2
	}
	ctx, cancel := context.WithCancel(ctx)
	c.closeReadCtx = ctx
	c.closeReadDone = make(chan struct{})
	c.closeReadMu.Unlock()

	go func() {
		defer close(c.closeReadDone)
		defer cancel()
		defer c.close()
		_, _, err := c.Reader(ctx)
		if err == nil {
			c.Close(StatusPolicyViolation, "unexpected data message")
		}
	}()
	return ctx
}

// closeReadWhenEventLoopOwns reports close without starting a second reader.
// The event loop already handles ping, pong, and close frames.
func (c *Conn) closeReadWhenEventLoopOwns(ctx context.Context) context.Context {
	c.closeReadMu.Lock()
	defer c.closeReadMu.Unlock()
	if c.closeReadCtx != nil {
		return c.closeReadCtx
	}
	ctx, cancel := context.WithCancel(ctx)
	c.closeReadCtx = ctx
	c.closeReadDone = make(chan struct{})
	go func() {
		<-c.closed
		cancel()
		close(c.closeReadDone)
	}()
	return ctx
}

// SetReadLimit sets the max number of bytes to read for a single message.
// It applies to the Reader and Read methods.
//
// By default, the connection has a message read limit of 32768 bytes.
//
// When the limit is hit, the connection will be closed with StatusMessageTooBig.
//
// Set to -1 to disable.
func (c *Conn) SetReadLimit(n int64) {
	if n >= 0 {
		// We read one more byte than the limit in case
		// there is a fin frame that needs to be read.
		n++
	}

	c.msgReader.limitReader.limit.Store(n)
}

const defaultReadLimit = 32768

func newMsgReader(c *Conn) *msgReader {
	mr := &msgReader{
		c:   c,
		fin: true,
	}
	mr.readFunc = mr.read

	mr.limitReader = newLimitReader(c, mr.readFunc, defaultReadLimit+1)
	return mr
}

func (mr *msgReader) resetFlate() {
	if mr.flateContextTakeover() {
		if mr.dict == nil {
			mr.dict = &slidingWindow{}
		}
		mr.dict.init(32768)
	}
	if mr.flateBufio == nil {
		if mr.c.brPool != nil {
			mr.flateBuf = mr.c.brPool.Get()
			mr.flateBufio = bufio.NewReaderSize(mr.readFunc, len(mr.flateBuf.Bytes()))
			mr.flateBufio.ResetBuffer(mr.readFunc, mr.flateBuf.Bytes())
		} else {
			mr.flateBufio = bufio.NewReader(mr.readFunc)
		}
	}

	if mr.flateContextTakeover() {
		mr.flateReader = getFlateReader(mr.flateBufio, mr.dict.buf)
	} else {
		mr.flateReader = getFlateReader(mr.flateBufio, nil)
	}
	mr.limitReader.r = mr.flateReader
	mr.flateTail.Reset(deflateMessageTail)
}

func (mr *msgReader) putFlateReader() {
	if mr.flateReader != nil {
		putFlateReader(mr.flateReader)
		mr.flateReader = nil
	}
}

func (mr *msgReader) close() {
	mr.c.readMu.forceLock()
	mr.putFlateReader()
	if mr.dict != nil {
		mr.dict.close()
		mr.dict = nil
	}
	if mr.flateBufio != nil {
		if mr.c.brPool != nil {
			mr.c.brPool.Put(mr.flateBuf)
		}
		mr.flateBuf = nil
	}

	if mr.c.client {
		mr.c.br = nil
	}
}

func (mr *msgReader) flateContextTakeover() bool {
	if mr.c.client {
		return !mr.c.copts.serverNoContextTakeover
	}
	return !mr.c.copts.clientNoContextTakeover
}

func (c *Conn) readRSV1Illegal(h header) bool {
	// If compression is disabled, rsv1 is illegal.
	if !c.flate() {
		return true
	}
	// rsv1 is only allowed on data frames beginning messages.
	if h.opcode != opText && h.opcode != opBinary {
		return true
	}
	return false
}

func (c *Conn) readLoop(ctx context.Context) (header, error) {
	for {
		h, err := c.readFrameHeader(ctx)
		if err != nil {
			return header{}, err
		}

		if h.rsv1 && c.readRSV1Illegal(h) || h.rsv2 || h.rsv3 {
			err := WrapProtocolViolation("received header with unexpected rsv bits set: %v:%v:%v", h.rsv1, h.rsv2, h.rsv3)
			c.writeError(StatusProtocolError, err)
			return header{}, err
		}

		if !c.client && !h.masked {
			return header{}, errors.New("received unmasked frame from client")
		}

		switch h.opcode {
		case opClose, opPing, opPong:
			err = c.handleControl(ctx, h)
			if err != nil {
				// Pass through CloseErrors when receiving a close frame.
				if h.opcode == opClose && CloseStatus(err) != -1 {
					return header{}, err
				}
				return header{}, WrapConnectionError(err, fmt.Sprintf("handle control frame %v", h.opcode))
			}
		case opText, opBinary:
			c.updateLastPongTime()
			return h, nil
		case opContinuation:
			return h, nil
		default:
			err := WrapProtocolViolation("received unknown opcode %v", h.opcode)
			c.writeError(StatusProtocolError, err)
			return header{}, err
		}
	}
}

// prepareRead sets the readTimeout context and returns a done function
// to be called after the read is done. It also returns an error if the
// connection is closed. The reference to the error is used to assign
// an error depending on if the connection closed or the context timed
// out during use. Typically the referenced error is a named return
// variable of the function calling this method.
func (c *Conn) prepareRead(ctx context.Context, err *error) (func(), error) {
	if ctx.Done() == nil {
		select {
		case <-c.closed:
			return nil, ErrNetworkClosed
		default:
		}
		return func() {}, nil
	}

	disarm, armErr := c.armRead(ctx)
	if armErr != nil {
		return nil, armErr
	}

	done := func() {
		disarm()
		select {
		case <-c.closed:
			if *err != nil {
				*err = ErrNetworkClosed
			}
		default:
		}
		if *err != nil && ctx.Err() != nil {
			*err = ctx.Err()
		}
	}

	c.closeStateMu.Lock()
	closeReceivedErr := c.closeReceivedErr
	c.closeStateMu.Unlock()
	if closeReceivedErr != nil {
		defer done()
		return nil, closeReceivedErr
	}

	return done, nil
}

func (c *Conn) readFrameHeader(ctx context.Context) (_ header, err error) {
	readDone, err := c.prepareRead(ctx, &err)
	if err != nil {
		return header{}, err
	}
	defer readDone()

	h, err := readFrameHeader(c.br, c.readHeaderBuf[:])
	if err != nil {
		return header{}, err
	}

	return h, nil
}

func (c *Conn) readFramePayload(ctx context.Context, p []byte) (_ int, err error) {
	readDone, err := c.prepareRead(ctx, &err)
	if err != nil {
		return 0, err
	}
	defer readDone()

	n, err := io.ReadFull(c.br, p)
	if err == nil && c.closedFlag.Load() {
		return n, ErrNetworkClosed
	}
	if err != nil {
		return n, WrapConnectionError(err, "read frame payload")
	}

	return n, err
}

// readMessagePayload reads the message payload from the connection.
func (c *Conn) readMessagePayload(ctx context.Context, h header) ([]byte, error) {
	if h.payloadLength < 0 || h.payloadLength > maxControlPayload {
		err := WrapProtocolViolation("received message frame payload with invalid length: %d", h.payloadLength)
		c.writeError(StatusProtocolError, err)
		return nil, err
	}

	if !h.fin {
		err := errors.New("received fragmented message frame")
		c.writeError(StatusProtocolError, err)
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()

	b := c.readControlBuf[:h.payloadLength]
	_, err := c.readFramePayload(ctx, b)
	if err != nil {
		return nil, err
	}

	if h.masked {
		mask(b, h.maskKey)
	}

	return b, nil
}

func (c *Conn) handleControl(ctx context.Context, h header) (err error) {
	b, err := c.readMessagePayload(ctx, h)
	if err != nil {
		return err
	}

	switch h.opcode {
	case opPing:
		// Copy out of readControlBuf before the handler returns. The next
		// control frame reuses that array.
		payload := append([]byte(nil), b...)
		if c.event != nil {
			if err := c.event.handlePing(ctx, c, payload); err != nil {
				return err
			}
		}
		return c.writeControl(ctx, opPong, payload)

	case opPong:
		c.updateLastPongTime()

		if c.event != nil {
			if err := c.event.handlePong(ctx, c, b); err != nil {
				return err
			}
		}

		c.activePingsMu.Lock()
		pong, ok := c.activePings[string(b)]
		c.activePingsMu.Unlock()
		if ok {
			select {
			case pong <- struct{}{}:
			default:
			}
		}
		return nil

	case opClose:
		// opClose
		ce, err := parseClosePayload(b)
		if err != nil {
			err = WrapConnectionError(err, "received invalid close payload")
			c.writeError(StatusProtocolError, err)
			return err
		}

		if c.event != nil {
			_ = c.event.handleClose(ctx, c, ce.Code, ce.Reason)
		}

		err = WrapConnectionError(ce, "received close frame")
		c.closeStateMu.Lock()
		c.closeReceivedErr = err
		closeSent := c.closeSentErr != nil
		c.closeStateMu.Unlock()

		// Only unlock readMu if this connection is being closed becaue
		// c.close will try to acquire the readMu lock. We unlock for
		// writeClose as well because it may also call c.close.
		if !closeSent {
			c.readMu.unlock()
			_ = c.writeClose(ce.Code, ce.Reason)
		}
		c.readMu.unlock()
		_ = c.close()
		return err

	default:
		// should not reach here, because handleControl only handles control frames
		return WrapProtocolViolation("unexpected opcode in handleControl: %v", h.opcode)
	}
}

func (c *Conn) reader(ctx context.Context) (_ MessageType, _ io.Reader, err error) {
	defer errd.Wrap(&err, "failed to get reader")

	err = c.readMu.lock(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer c.readMu.unlock()

	if !c.msgReader.fin {
		return 0, nil, errors.New("previous message not read to completion")
	}

	h, err := c.readLoop(ctx)
	if err != nil {
		return 0, nil, err
	}

	if h.opcode == opContinuation {
		err := errors.New("received continuation frame without text or binary frame")
		c.writeError(StatusProtocolError, err)
		return 0, nil, err
	}

	c.msgReader.reset(ctx, h)

	return MessageType(h.opcode), c.msgReader, nil
}

type msgReader struct {
	c *Conn

	ctx         context.Context
	flate       bool
	flateReader io.Reader
	flateBufio  *bufio.Reader
	flateBuf    *pool.Buffer
	flateTail   strings.Reader
	limitReader *limitReader
	dict        *slidingWindow

	fin           bool
	payloadLength int64
	maskKey       uint32

	// util.ReaderFunc(mr.Read) to avoid continuous allocations.
	readFunc util.ReaderFunc
}

func (mr *msgReader) reset(ctx context.Context, h header) {
	mr.ctx = ctx
	mr.flate = h.rsv1
	mr.limitReader.reset(mr.readFunc)

	if mr.flate {
		mr.resetFlate()
	}

	mr.setFrame(h)
}

func (mr *msgReader) setFrame(h header) {
	mr.fin = h.fin
	mr.payloadLength = h.payloadLength
	mr.maskKey = h.maskKey
}

func (mr *msgReader) Read(p []byte) (n int, err error) {
	err = mr.c.readMu.lock(mr.ctx)
	if err != nil {
		return 0, WrapConnectionError(err, "read message")
	}
	defer mr.c.readMu.unlock()

	n, err = mr.limitReader.Read(p)
	if mr.flate && mr.flateContextTakeover() {
		p = p[:n]
		mr.dict.write(p)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) && mr.fin && mr.flate {
		mr.putFlateReader()
		return n, io.EOF
	}
	if err != nil {
		return n, WrapConnectionError(err, "read message")
	}
	return n, nil
}

func (mr *msgReader) read(p []byte) (int, error) {
	for {
		if mr.payloadLength == 0 {
			if mr.fin {
				if mr.flate {
					return mr.flateTail.Read(p)
				}
				return 0, io.EOF
			}

			h, err := mr.c.readLoop(mr.ctx)
			if err != nil {
				return 0, err
			}
			if h.opcode != opContinuation {
				err := errors.New("received new data message without finishing the previous message")
				mr.c.writeError(StatusProtocolError, err)
				return 0, err
			}
			mr.setFrame(h)

			continue
		}

		if int64(len(p)) > mr.payloadLength {
			p = p[:mr.payloadLength]
		}

		n, err := mr.c.readFramePayload(mr.ctx, p)
		if err != nil {
			return n, err
		}

		mr.payloadLength -= int64(n)

		if !mr.c.client {
			mr.maskKey = mask(p, mr.maskKey)
		}

		return n, nil
	}
}

type limitReader struct {
	c     *Conn
	r     io.Reader
	limit atomic.Int64
	n     int64
}

func newLimitReader(c *Conn, r io.Reader, limit int64) *limitReader {
	lr := &limitReader{
		c: c,
	}
	lr.limit.Store(limit)
	lr.reset(r)
	return lr
}

func (lr *limitReader) reset(r io.Reader) {
	lr.n = lr.limit.Load()
	lr.r = r
}

func (lr *limitReader) Read(p []byte) (int, error) {
	if lr.n < 0 {
		return lr.r.Read(p)
	}

	if lr.n == 0 {
		err := WrapProtocolViolation("read limited at %v bytes", lr.limit.Load())
		lr.c.writeError(StatusMessageTooBig, err)
		return 0, err
	}

	if int64(len(p)) > lr.n {
		p = p[:lr.n]
	}
	n, err := lr.r.Read(p)
	lr.n -= int64(n)
	if lr.n < 0 {
		lr.n = 0
	}
	return n, err
}

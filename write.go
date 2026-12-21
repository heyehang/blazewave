//go:build !js

package blazewave

import (
	"compress/flate"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/heyehang/blazewave/v2/internal/bufio"
	"github.com/heyehang/blazewave/v2/internal/errd"
	"github.com/heyehang/blazewave/v2/internal/util"
)

// Writer returns a writer bounded by the context that will write
// a WebSocket message of type dataType to the connection.
//
// You must close the writer once you have written the entire message.
//
// Only one writer can be open at a time, multiple calls will block until the previous writer
// is closed.
func (c *Conn) Writer(ctx context.Context, typ MessageType) (io.WriteCloser, error) {
	w, err := c.writer(ctx, typ)
	if err != nil {
		return nil, WrapConnectionError(err, "get writer")
	}
	return w, nil
}

// Write writes a message to the connection.
//
// See the Writer method if you want to stream a message.
//
// If compression is disabled or the compression threshold is not met, then it
// will write the message in a single frame.
func (c *Conn) Write(ctx context.Context, typ MessageType, p []byte) error {
	closed := c.closedFlag.Load()
	if closed {
		return ErrNetworkClosed
	}
	_, err := c.write(ctx, typ, p)
	if err != nil && IsNetworkClosed(err) {
		return ErrNetworkClosed
	}
	if err != nil {
		return WrapConnectionError(err, "write message")
	}
	return nil
}

// WriteParts writes one message whose payload is the concatenation of parts.
// The parts are copied once into the frame buffer.
func (c *Conn) WriteParts(ctx context.Context, typ MessageType, parts ...[]byte) error {
	closed := c.closedFlag.Load()
	if closed {
		return ErrNetworkClosed
	}
	payloadLen := 0
	for _, part := range parts {
		payloadLen += len(part)
	}
	if !c.flate() && !c.client && ctx.Done() == nil {
		_, err := c.writePlainParts(opcode(typ), parts, payloadLen)
		if err != nil && IsNetworkClosed(err) {
			return ErrNetworkClosed
		}
		if err != nil {
			return WrapConnectionError(err, "write message")
		}
		return nil
	}
	buf, pooled := joinParts(parts, payloadLen)
	err := c.Write(ctx, typ, buf)
	if pooled != nil {
		defaultFrameBufs.release(pooled)
	}
	return err
}

// WriteFrame writes one already encoded server frame. The caller keeps frame
// alive until WriteFrame returns. On the plain server path this is one syscall.
func (c *Conn) WriteFrame(ctx context.Context, frame []byte) error {
	closed := c.closedFlag.Load()
	if closed {
		return ErrNetworkClosed
	}
	if c.client {
		return errors.New("blazewave: WriteFrame requires a server connection")
	}
	if !c.flate() && ctx.Done() == nil {
		if err := c.plainMu.lock(ctx); err != nil {
			return err
		}
		defer c.plainMu.unlock()
		if err := c.preparePlainWrite(); err != nil {
			return err
		}
		_, err := c.rwc.Write(frame)
		if err != nil {
			return WrapConnectionError(err, "write frame")
		}
		return nil
	}
	if len(frame) < 2 {
		return errors.New("blazewave: short frame")
	}
	hdrLen := 2
	switch frame[1] & 0x7F {
	case 126:
		hdrLen = 4
	case 127:
		hdrLen = 10
	}
	if len(frame) < hdrLen {
		return errors.New("blazewave: short frame")
	}
	return c.Write(ctx, MessageType(frame[0]&0x0F), frame[hdrLen:])
}

// WriteFrames writes already encoded server frames. On the plain server path
// the frames share one syscall.
func (c *Conn) WriteFrames(ctx context.Context, frames [][]byte) error {
	if len(frames) == 0 {
		return nil
	}
	if len(frames) == 1 {
		return c.WriteFrame(ctx, frames[0])
	}
	closed := c.closedFlag.Load()
	if closed {
		return ErrNetworkClosed
	}
	if !c.client && !c.flate() && ctx.Done() == nil {
		if err := c.plainMu.lock(ctx); err != nil {
			return err
		}
		defer c.plainMu.unlock()
		if err := c.preparePlainWrite(); err != nil {
			return err
		}
		total := 0
		for _, frame := range frames {
			total += len(frame)
		}
		var stack [2 + 512]byte
		var buf, pooled []byte
		if total <= len(stack) {
			buf = stack[:total]
		} else {
			pooled = defaultFrameBufs.acquire(total)
			buf = pooled[:total]
		}
		off := 0
		for _, frame := range frames {
			off += copy(buf[off:], frame)
		}
		_, err := c.rwc.Write(buf)
		if pooled != nil {
			defaultFrameBufs.release(pooled)
		}
		if err != nil {
			return WrapConnectionError(err, "write frame")
		}
		return nil
	}
	for _, frame := range frames {
		if err := c.WriteFrame(ctx, frame); err != nil {
			return err
		}
	}
	return nil
}

// AppendServerFrame appends one unmasked server frame for payload to dst.
func AppendServerFrame(dst []byte, typ MessageType, payload []byte) []byte {
	hdrLen := frameHeaderLen(len(payload))
	start := len(dst)
	dst = append(dst, make([]byte, hdrLen+len(payload))...)
	encodePlainFrame(dst[start:], opcode(typ), [][]byte{payload}, len(payload))
	return dst
}

// WriteFrameBatch writes several messages. On the plain server path the frames
// share one syscall. Other paths write each message in turn.
func (c *Conn) WriteFrameBatch(ctx context.Context, typ MessageType, frames [][][]byte) error {
	if len(frames) == 0 {
		return nil
	}
	if len(frames) == 1 {
		return c.WriteParts(ctx, typ, frames[0]...)
	}
	closed := c.closedFlag.Load()
	if closed {
		return ErrNetworkClosed
	}
	if !c.flate() && !c.client && ctx.Done() == nil {
		err := c.writePlainBatch(opcode(typ), frames)
		if err != nil && IsNetworkClosed(err) {
			return ErrNetworkClosed
		}
		if err != nil {
			return WrapConnectionError(err, "write message")
		}
		return nil
	}
	for _, parts := range frames {
		if err := c.WriteParts(ctx, typ, parts...); err != nil {
			return err
		}
	}
	return nil
}

func joinParts(parts [][]byte, payloadLen int) ([]byte, []byte) {
	if payloadLen == 0 {
		return nil, nil
	}
	var buf []byte
	var pooled []byte
	if payloadLen <= 512 {
		var stack [512]byte
		buf = stack[:payloadLen]
	} else {
		pooled = defaultFrameBufs.acquire(payloadLen)
		buf = pooled
	}
	off := 0
	for _, part := range parts {
		off += copy(buf[off:], part)
	}
	if pooled == nil {
		out := make([]byte, payloadLen)
		copy(out, buf)
		return out, nil
	}
	return buf, pooled
}

type msgWriter struct {
	c *Conn

	mu      *mu
	writeMu *mu
	closed  bool

	ctx    context.Context
	opcode opcode
	flate  bool

	trimWriter  *trimLastFourBytesWriter
	flateWriter *flate.Writer
}

func newMsgWriter(c *Conn) *msgWriter {
	mw := &msgWriter{
		c:       c,
		mu:      newMu(c),
		writeMu: newMu(c),
	}
	return mw
}

func (mw *msgWriter) ensureFlate() {
	if mw.trimWriter == nil {
		mw.trimWriter = &trimLastFourBytesWriter{
			w: util.WriterFunc(mw.write),
		}
	}

	if mw.flateWriter == nil {
		mw.flateWriter = getFlateWriter(mw.trimWriter)
	}
	mw.flate = true
}

func (mw *msgWriter) flateContextTakeover() bool {
	if mw.c.client {
		return !mw.c.copts.clientNoContextTakeover
	}
	return !mw.c.copts.serverNoContextTakeover
}

func (c *Conn) writer(ctx context.Context, typ MessageType) (io.WriteCloser, error) {
	if c.closedFlag.Load() {
		return nil, ErrNetworkClosed
	}
	err := c.msgWriter.reset(ctx, typ)
	if err != nil && IsNetworkClosed(err) {
		return nil, ErrNetworkClosed
	}
	if err != nil {
		return nil, err
	}
	return c.msgWriter, nil
}

func (c *Conn) write(ctx context.Context, typ MessageType, p []byte) (int, error) {
	if c.closedFlag.Load() {
		return 0, ErrNetworkClosed
	}
	if !c.flate() && !c.client && ctx.Done() == nil {
		n, err := c.writePlain(opcode(typ), p)
		if err != nil && IsNetworkClosed(err) {
			return n, ErrNetworkClosed
		}
		return n, err
	}
	mw, err := c.writer(ctx, typ)
	if err != nil {
		return 0, err
	}

	if !c.flate() {
		defer c.msgWriter.mu.unlock()
		return c.writeFrame(ctx, true, false, c.msgWriter.opcode, p)
	}

	n, err := mw.Write(p)
	if err != nil {
		return n, err
	}

	err = mw.Close()
	return n, err
}

func (mw *msgWriter) reset(ctx context.Context, typ MessageType) error {
	err := mw.mu.lock(ctx)
	if err != nil {
		return err
	}

	mw.ctx = ctx
	mw.opcode = opcode(typ)
	mw.flate = false
	mw.closed = false

	mw.trimWriter.reset()

	return nil
}

func (mw *msgWriter) putFlateWriter() {
	if mw.flateWriter != nil {
		putFlateWriter(mw.flateWriter)
		mw.flateWriter = nil
	}
}

// Write writes the given bytes to the WebSocket connection.
func (mw *msgWriter) Write(p []byte) (_ int, err error) {
	err = mw.writeMu.lock(mw.ctx)
	if err != nil {
		return 0, WrapConnectionError(err, "write message")
	}
	defer mw.writeMu.unlock()

	if mw.closed {
		return 0, errors.New("cannot use closed writer")
	}

	defer func() {
		if err != nil {
			err = WrapConnectionError(err, "write message")
		}
	}()

	if mw.c.flate() {
		// Only enables flate if the length crosses the
		// threshold on the first frame
		if mw.opcode != opContinuation && len(p) >= mw.c.flateThreshold {
			mw.ensureFlate()
		}
	}

	if mw.flate {
		return mw.flateWriter.Write(p)
	}

	return mw.write(p)
}

func (mw *msgWriter) write(p []byte) (int, error) {
	n, err := mw.c.writeFrame(mw.ctx, false, mw.flate, mw.opcode, p)
	if err != nil {
		return n, WrapConnectionError(err, "write data frame")
	}
	mw.opcode = opContinuation
	return n, nil
}

// Close flushes the frame to the connection.
func (mw *msgWriter) Close() (err error) {
	defer errd.Wrap(&err, "failed to close writer")

	err = mw.writeMu.lock(mw.ctx)
	if err != nil {
		return err
	}
	defer mw.writeMu.unlock()

	if mw.closed {
		return errors.New("writer already closed")
	}
	mw.closed = true

	if mw.flate {
		err = mw.flateWriter.Flush()
		if err != nil {
			return WrapConnectionError(err, "flush flate")
		}
	}

	_, err = mw.c.writeFrame(mw.ctx, true, mw.flate, mw.opcode, nil)
	if err != nil {
		return WrapConnectionError(err, "write fin frame")
	}

	if mw.flate && !mw.flateContextTakeover() {
		mw.putFlateWriter()
	}
	mw.mu.unlock()
	return nil
}

func (mw *msgWriter) close() {
	mw.writeMu.forceLock()
	mw.putFlateWriter()
}

func (c *Conn) writeControl(ctx context.Context, opcode opcode, p []byte) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()

	_, err := c.writeFrame(ctx, true, false, opcode, p)
	if err != nil {
		return WrapConnectionError(err, fmt.Sprintf("write control frame %v", opcode))
	}
	return nil
}

// WriteControl writes a control frame to the connection.
// This is used for ping, pong, and close frames.
func (c *Conn) WriteControl(ctx context.Context, opcode opcode, p []byte) error {
	return c.writeControl(ctx, opcode, p)
}

// writeFrame handles all writes to the connection.
func (c *Conn) writeFrame(ctx context.Context, fin bool, flate bool, opcode opcode, p []byte) (_ int, err error) {
	err = c.plainMu.lock(ctx)
	if err != nil {
		return 0, err
	}
	defer c.plainMu.unlock()

	err = c.writeFrameMu.lock(ctx)
	if err != nil {
		return 0, err
	}
	defer c.writeFrameMu.unlock()

	defer func() {
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			} else if c.isClosed() {
				err = ErrNetworkClosed
			}
			err = WrapConnectionError(err, "write frame")
		}
	}()

	c.closeStateMu.Lock()
	closeSentErr := c.closeSentErr
	c.closeStateMu.Unlock()
	if closeSentErr != nil {
		return 0, ErrNetworkClosed
	}

	disarm, err := c.armTimeout(ctx)
	if err != nil {
		return 0, err
	}
	defer disarm()

	if err = c.beginWriteBuf(); err != nil {
		return 0, err
	}
	defer c.endWriteBuf()

	c.writeHeader.fin = fin
	c.writeHeader.opcode = opcode
	c.writeHeader.payloadLength = int64(len(p))

	if c.client {
		c.writeHeader.masked = true
		_, err = io.ReadFull(rand.Reader, c.writeHeaderBuf[:4])
		if err != nil {
			return 0, WrapConnectionError(err, "generate masking key")
		}
		c.writeHeader.maskKey = binary.LittleEndian.Uint32(c.writeHeaderBuf[:])
	}

	c.writeHeader.rsv1 = false
	if flate && (opcode == opText || opcode == opBinary) {
		c.writeHeader.rsv1 = true
	}

	err = writeFrameHeader(c.writeHeader, c.bw, c.writeHeaderBuf[:])
	if err != nil {
		return 0, err
	}

	n, err := c.writeFramePayload(p)
	if err != nil {
		return n, err
	}

	if c.writeHeader.fin {
		err = c.bw.Flush()
		if err != nil {
			return n, WrapConnectionError(err, "flush buffer")
		}
	}

	if opcode == opClose {
		c.closeStateMu.Lock()
		c.closeSentErr = WrapConnectionError(ErrNetworkClosed, "sent close frame")
		closeReceived := c.closeReceivedErr != nil
		c.closeStateMu.Unlock()

		if closeReceived {
			c.writeFrameMu.unlock()
			_ = c.close()
		}
	}

	return n, nil
}

// writePlain writes one unmasked server frame with a single syscall.
// It is used when the caller has no deadline and compression is off.
func (c *Conn) writePlain(op opcode, p []byte) (int, error) {
	return c.writePlainParts(op, [][]byte{p}, len(p))
}

func (c *Conn) writePlainParts(op opcode, parts [][]byte, payloadLen int) (int, error) {
	if err := c.plainMu.lock(context.Background()); err != nil {
		return 0, err
	}
	defer c.plainMu.unlock()
	if err := c.preparePlainWrite(); err != nil {
		return 0, err
	}
	total := frameHeaderLen(payloadLen) + payloadLen
	var stack [2 + 512]byte
	var buf, pooled []byte
	if total <= len(stack) {
		buf = stack[:total]
	} else {
		pooled = defaultFrameBufs.acquire(total)
		buf = pooled[:total]
	}
	encodePlainFrame(buf, op, parts, payloadLen)
	_, err := c.rwc.Write(buf)
	if pooled != nil {
		defaultFrameBufs.release(pooled)
	}
	if err != nil {
		return 0, WrapConnectionError(err, "write frame")
	}
	return payloadLen, nil
}

func (c *Conn) writePlainBatch(op opcode, frames [][][]byte) error {
	if err := c.plainMu.lock(context.Background()); err != nil {
		return err
	}
	defer c.plainMu.unlock()
	if err := c.preparePlainWrite(); err != nil {
		return err
	}
	total := 0
	var lensStack [32]int
	var payloadLens []int
	if len(frames) <= len(lensStack) {
		payloadLens = lensStack[:len(frames)]
	} else {
		payloadLens = make([]int, len(frames))
	}
	for i, parts := range frames {
		n := 0
		for _, part := range parts {
			n += len(part)
		}
		payloadLens[i] = n
		total += frameHeaderLen(n) + n
	}
	var stack [2 + 512]byte
	var buf, pooled []byte
	if total <= len(stack) {
		buf = stack[:total]
	} else {
		pooled = defaultFrameBufs.acquire(total)
		buf = pooled[:total]
	}
	off := 0
	for i, parts := range frames {
		n := frameHeaderLen(payloadLens[i]) + payloadLens[i]
		encodePlainFrame(buf[off:off+n], op, parts, payloadLens[i])
		off += n
	}
	_, err := c.rwc.Write(buf)
	if pooled != nil {
		defaultFrameBufs.release(pooled)
	}
	if err != nil {
		return WrapConnectionError(err, "write frame")
	}
	return nil
}

func (c *Conn) preparePlainWrite() error {
	if c.closedFlag.Load() {
		return ErrNetworkClosed
	}
	if c.bw != nil && c.bw.Buffered() > 0 {
		if err := c.bw.Flush(); err != nil {
			return WrapConnectionError(err, "flush buffer")
		}
	}
	return nil
}

func frameHeaderLen(payloadLen int) int {
	if payloadLen >= 126 && payloadLen <= 0xFFFF {
		return 4
	}
	if payloadLen > 0xFFFF {
		return 10
	}
	return 2
}

func encodePlainFrame(buf []byte, op opcode, parts [][]byte, payloadLen int) {
	hdrLen := frameHeaderLen(payloadLen)
	buf[0] = 0x80 | byte(op)
	switch hdrLen {
	case 2:
		buf[1] = byte(payloadLen)
	case 4:
		buf[1] = 126
		binary.BigEndian.PutUint16(buf[2:], uint16(payloadLen))
	default:
		buf[1] = 127
		binary.BigEndian.PutUint64(buf[2:], uint64(payloadLen))
	}
	off := hdrLen
	for _, part := range parts {
		off += copy(buf[off:], part)
	}
}

func (c *Conn) writeFramePayload(p []byte) (n int, err error) {
	defer errd.Wrap(&err, "failed to write frame payload")

	if !c.writeHeader.masked {
		n, err = c.bw.Write(p)
		if err == nil && c.closedFlag.Load() {
			return n, ErrNetworkClosed
		}
		return n, err
	}

	maskKey := c.writeHeader.maskKey
	for len(p) > 0 {
		// If the buffer is full, we need to flush.
		if c.bw.Available() == 0 {
			err = c.bw.Flush()
			if err != nil {
				return n, err
			}
		}

		// Start of next write in the buffer.
		i := c.bw.Buffered()

		j := min(len(p), c.bw.Available())

		_, err := c.bw.Write(p[:j])
		if err == nil && c.closedFlag.Load() {
			return n, ErrNetworkClosed
		}
		if err != nil {
			return n, err
		}

		maskKey = mask(c.writeBuf[i:c.bw.Buffered()], maskKey)

		p = p[j:]
		n += j
	}

	return n, nil
}

// extractBufioWriterBuf grabs the []byte backing a *bufio.Writer
// and returns it.
func extractBufioWriterBuf(bw *bufio.Writer, w io.Writer) []byte {
	var writeBuf []byte
	bw.Reset(util.WriterFunc(func(p2 []byte) (int, error) {
		writeBuf = p2[:cap(p2)]
		return len(p2), nil
	}))

	bw.WriteByte(0)
	bw.Flush()

	bw.Reset(w)

	return writeBuf
}

func (c *Conn) writeError(code StatusCode, err error) {
	c.writeClose(code, err.Error())
}

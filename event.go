package blazewave

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// EventArgs struct for all event types (exported)
type EventArgs struct {
	Conn    *Conn
	Payload []byte
	Error   error
	Code    StatusCode
	Reason  string
}

type HandlerFunc func(ctx context.Context, args *EventArgs) error

type MiddlewareFunc func(next HandlerFunc) HandlerFunc

type (
	payloadHandler = func(ctx context.Context, conn *Conn, payload []byte) error
	errorHandler   = func(ctx context.Context, conn *Conn, err error) error
	closeHandler   = func(ctx context.Context, conn *Conn, code StatusCode, reason string) error
	connHandler    = func(ctx context.Context, conn *Conn) error
)

type eventKind int

const (
	kindText eventKind = iota
	kindBinary
	kindError
	kindClose
	kindConnect
	kindDisconnect
	kindPing
	kindPong
	kindCount
)

type handlerSet struct {
	text, binary, ping, pong []payloadHandler
	errs                     []errorHandler
	closes                   []closeHandler
	connect, disconnect      []connHandler
}

func (h handlerSet) clone() handlerSet {
	return handlerSet{
		text:       slices.Clone(h.text),
		binary:     slices.Clone(h.binary),
		ping:       slices.Clone(h.ping),
		pong:       slices.Clone(h.pong),
		errs:       slices.Clone(h.errs),
		closes:     slices.Clone(h.closes),
		connect:    slices.Clone(h.connect),
		disconnect: slices.Clone(h.disconnect),
	}
}

// eventSnapshot must not be mutated after it is published.
type eventSnapshot struct {
	handlerSet
	// chained holds every handler already wrapped by the middleware stack.
	// It is empty when no middleware is registered, so dispatch can call the
	// typed handlers directly without building EventArgs.
	chained [kindCount][]HandlerFunc
}

var emptySnapshot = &eventSnapshot{}

// Event dispatches connection events. Registration is copy-on-write: dispatch
// reads an immutable snapshot without locking, so handlers and middleware may
// be added while connections are live.
type Event struct {
	mu   sync.Mutex
	raw  handlerSet
	mws  []MiddlewareFunc
	snap atomic.Pointer[eventSnapshot]
}

func NewEvent() *Event {
	return &Event{}
}

// Middleware registration
func (e *Event) Use(mw MiddlewareFunc) {
	e.update(func() { e.mws = append(e.mws, mw) })
}

// Registration methods (type-safe user API)
func (e *Event) OnTextMessage(h ...func(ctx context.Context, conn *Conn, payload []byte) error) {
	e.update(func() { e.raw.text = append(e.raw.text, h...) })
}
func (e *Event) OnBinaryMessage(h ...func(ctx context.Context, conn *Conn, payload []byte) error) {
	e.update(func() { e.raw.binary = append(e.raw.binary, h...) })
}
func (e *Event) OnError(h ...func(ctx context.Context, conn *Conn, err error) error) {
	e.update(func() { e.raw.errs = append(e.raw.errs, h...) })
}
func (e *Event) OnClose(h ...func(ctx context.Context, conn *Conn, code StatusCode, reason string) error) {
	e.update(func() { e.raw.closes = append(e.raw.closes, h...) })
}
func (e *Event) OnConnect(h ...func(ctx context.Context, conn *Conn) error) {
	e.update(func() { e.raw.connect = append(e.raw.connect, h...) })
}
func (e *Event) OnDisconnect(h ...func(ctx context.Context, conn *Conn) error) {
	e.update(func() { e.raw.disconnect = append(e.raw.disconnect, h...) })
}
func (e *Event) OnPing(h ...func(ctx context.Context, conn *Conn, payload []byte) error) {
	e.update(func() { e.raw.ping = append(e.raw.ping, h...) })
}
func (e *Event) OnPong(h ...func(ctx context.Context, conn *Conn, payload []byte) error) {
	e.update(func() { e.raw.pong = append(e.raw.pong, h...) })
}

func (e *Event) update(mutate func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	mutate()

	s := &eventSnapshot{handlerSet: e.raw.clone()}
	if len(e.mws) > 0 {
		s.chained[kindText] = e.chain(adapt(s.text, payloadArgs))
		s.chained[kindBinary] = e.chain(adapt(s.binary, payloadArgs))
		s.chained[kindPing] = e.chain(adapt(s.ping, payloadArgs))
		s.chained[kindPong] = e.chain(adapt(s.pong, payloadArgs))
		s.chained[kindError] = e.chain(adapt(s.errs, errorArgs))
		s.chained[kindClose] = e.chain(adapt(s.closes, closeArgs))
		s.chained[kindConnect] = e.chain(adapt(s.connect, connArgs))
		s.chained[kindDisconnect] = e.chain(adapt(s.disconnect, connArgs))
	}
	e.snap.Store(s)
}

func (e *Event) chain(hs []HandlerFunc) []HandlerFunc {
	for i, h := range hs {
		for j := len(e.mws) - 1; j >= 0; j-- {
			h = e.mws[j](h)
		}
		hs[i] = h
	}
	return hs
}

func (e *Event) load() *eventSnapshot {
	if s := e.snap.Load(); s != nil {
		return s
	}
	return emptySnapshot
}

func adapt[H any](hs []H, call func(H) HandlerFunc) []HandlerFunc {
	out := make([]HandlerFunc, len(hs))
	for i, h := range hs {
		out[i] = call(h)
	}
	return out
}

func payloadArgs(h payloadHandler) HandlerFunc {
	return func(ctx context.Context, args *EventArgs) error { return h(ctx, args.Conn, args.Payload) }
}
func errorArgs(h errorHandler) HandlerFunc {
	return func(ctx context.Context, args *EventArgs) error { return h(ctx, args.Conn, args.Error) }
}
func closeArgs(h closeHandler) HandlerFunc {
	return func(ctx context.Context, args *EventArgs) error {
		return h(ctx, args.Conn, args.Code, args.Reason)
	}
}
func connArgs(h connHandler) HandlerFunc {
	return func(ctx context.Context, args *EventArgs) error { return h(ctx, args.Conn) }
}

func runChained(ctx context.Context, hs []HandlerFunc, args *EventArgs) error {
	for _, h := range hs {
		if err := h(ctx, args); err != nil {
			return err
		}
	}
	return nil
}

// Event dispatchers. Without middleware they call typed handlers directly and
// allocate nothing; with middleware they build one EventArgs per dispatch.
func (e *Event) handleMessage(ctx context.Context, conn *Conn, messageType MessageType, payload []byte) error {
	s := e.load()
	switch messageType {
	case MessageText:
		return dispatchPayload(ctx, s.text, s.chained[kindText], conn, payload)
	case MessageBinary:
		return dispatchPayload(ctx, s.binary, s.chained[kindBinary], conn, payload)
	}
	return nil
}

func (e *Event) handlePing(ctx context.Context, conn *Conn, payload []byte) error {
	s := e.load()
	return dispatchPayload(ctx, s.ping, s.chained[kindPing], conn, payload)
}

func (e *Event) handlePong(ctx context.Context, conn *Conn, payload []byte) error {
	s := e.load()
	return dispatchPayload(ctx, s.pong, s.chained[kindPong], conn, payload)
}

func dispatchPayload(ctx context.Context, hs []payloadHandler, chained []HandlerFunc, conn *Conn, payload []byte) error {
	if len(chained) > 0 {
		return runChained(ctx, chained, &EventArgs{Conn: conn, Payload: payload})
	}
	for _, h := range hs {
		if err := h(ctx, conn, payload); err != nil {
			return err
		}
	}
	return nil
}

func (e *Event) handleError(ctx context.Context, conn *Conn, err error) error {
	s := e.load()
	if chained := s.chained[kindError]; len(chained) > 0 {
		return runChained(ctx, chained, &EventArgs{Conn: conn, Error: err})
	}
	for _, h := range s.errs {
		if err2 := h(ctx, conn, err); err2 != nil {
			return err2
		}
	}
	return nil
}

func (e *Event) handleClose(ctx context.Context, conn *Conn, code StatusCode, reason string) error {
	s := e.load()
	if chained := s.chained[kindClose]; len(chained) > 0 {
		return runChained(ctx, chained, &EventArgs{Conn: conn, Code: code, Reason: reason})
	}
	for _, h := range s.closes {
		if err := h(ctx, conn, code, reason); err != nil {
			return err
		}
	}
	return nil
}

func (e *Event) handleConnect(ctx context.Context, conn *Conn) error {
	s := e.load()
	return dispatchConn(ctx, s.connect, s.chained[kindConnect], conn)
}

func (e *Event) handleDisconnect(ctx context.Context, conn *Conn) error {
	s := e.load()
	return dispatchConn(ctx, s.disconnect, s.chained[kindDisconnect], conn)
}

func dispatchConn(ctx context.Context, hs []connHandler, chained []HandlerFunc, conn *Conn) error {
	if len(chained) > 0 {
		return runChained(ctx, chained, &EventArgs{Conn: conn})
	}
	for _, h := range hs {
		if err := h(ctx, conn); err != nil {
			return err
		}
	}
	return nil
}

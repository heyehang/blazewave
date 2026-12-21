# Connections and events

English | [中文](../zh/reference/conn-and-events.md)

## Event callbacks

Both `Server` and `Client` embed `*Event`, and callbacks are registered on them. A `Server` has exactly one `Event`, shared by all connections it accepts.

| Method                | Callback signature                                       | When it fires                                                                                      |
| --------------------- | -------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `OnConnect`           | `func(ctx, *Conn) error`                                 | After the handshake completes and the read loop starts; runs synchronously before `Accept` returns |
| `OnTextMessage`       | `func(ctx, *Conn, payload []byte) error`                 | A complete text message is received (fragments merged, decompressed)                               |
| `OnBinaryMessage`     | Same as above                                            | A complete binary message is received                                                              |
| `OnPing`              | `func(ctx, *Conn, payload []byte) error`                 | A ping is received; a pong is sent automatically after the callback returns                        |
| `OnPong`              | `func(ctx, *Conn, payload []byte) error`                 | A pong is received                                                                                 |
| `OnClose`             | `func(ctx, *Conn, code StatusCode, reason string) error` | The peer's close frame is received                                                                 |
| `OnDisconnect`        | `func(ctx, *Conn) error`                                 | When the connection closes, once per connection, regardless of the reason                          |
| `OnError`             | `func(ctx, *Conn, err error) error`                      | When a message callback returns an error                                                           |
| `Use(MiddlewareFunc)` | `func(next HandlerFunc) HandlerFunc`                     | Wraps all of the callbacks above                                                                   |

Rules:

- **Message callbacks fire only on server connections** (and on WASM clients). Client connections on native platforms must use `Read`; client `OnConnect` and `OnDisconnect` do fire.
- **`payload` is valid only during the callback**; the next message overwrites it. Copy it first if you need to keep it.
- **Message, ping, pong and close callbacks run serially in the connection's read goroutine.** A blocking callback blocks reads on that connection but does not affect other connections.
- **`OnConnect` and `OnDisconnect` do not run in the read goroutine**: when `OnConnect` runs, the read loop has already started, so the callback for the first message may run concurrently with it; `OnDisconnect` runs in whichever goroutine triggered the close (the read loop, the heartbeat, or the caller whose write failed). To prepare connection state before the first message, use `DynamicPools.Init`; see [Configure buffer pools](../how-to/buffer-pools.md#initialize-the-connection-before-the-read-loop-starts).
- **Consequences of a callback returning an error**:

  | Callback                                          | When it returns an error                                                |
  | ------------------------------------------------- | ----------------------------------------------------------------------- |
  | Message callbacks                                 | `OnError` fires, then the connection is closed                          |
  | `OnPing` / `OnPong`                               | The connection is closed (no pong is sent, and `OnError` does not fire) |
  | `OnConnect`, `OnClose`, `OnDisconnect`, `OnError` | Ignored                                                                 |

- On a read error (peer disconnect, protocol error, message exceeding the read limit), the connection is closed directly and `OnDisconnect` fires; `OnError` does not fire.
- When multiple callbacks are registered for the same event type, they run in registration order and stop at the first one that returns an error.
- Registration is copy-on-write, so you can register after connections are established, and the registration applies to subsequent events. Without middleware, dispatch allocates nothing; with middleware, each dispatch allocates one `EventArgs`.

## `Conn`

### Writing

| Method                                     | Description                                                                         |
| ------------------------------------------ | ----------------------------------------------------------------------------------- |
| `Write(ctx, typ, p)`                       | Writes one message                                                                  |
| `WriteParts(ctx, typ, parts...)`           | Writes one message made of multiple parts without concatenating them first          |
| `Writer(ctx, typ) (io.WriteCloser, error)` | Streams one message; the message ends on `Close`                                    |
| `WriteFrame(ctx, frame)`                   | Writes one pre-encoded server frame; server only                                    |
| `WriteFrames(ctx, frames)`                 | Writes multiple pre-encoded server frames, in a single system call on the fast path |
| `WriteFrameBatch(ctx, typ, frames)`        | Writes multiple unencoded messages, in a single system call on the fast path        |
| `AppendServerFrame(dst, typ, payload)`     | Package-level function that encodes an unmasked server frame                        |
| `SetWriteDeadline(t)`                      | Sets the deadline directly on the underlying socket; the zero value clears it       |

Server connections without compression and with a `ctx` that has no `Done` use the direct-write fast path; see [Write pre-encoded frames](../how-to/write-prebuilt-frames.md#fast-path-conditions). Writes can be called concurrently from multiple goroutines.

### Reading (clients, or connections without event dispatch)

| Method                                        | Description                                                                                                                                       |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Read(ctx) (MessageType, []byte, error)`      | Reads one complete message                                                                                                                        |
| `Reader(ctx) (MessageType, io.Reader, error)` | Streams one message                                                                                                                               |
| `CloseRead(ctx) context.Context`              | Starts a goroutine that reads and discards all data messages, for write-only connections; the returned ctx is canceled when the connection closes |
| `SetReadLimit(n)`                             | Per-message limit, default 32768 bytes                                                                                                            |
| `ReadOwnedByEventLoop() bool`                 | Whether reads are owned exclusively by the server read loop                                                                                       |

Calling `Read` / `Reader` on a server event connection returns `ErrEventLoopOwnsRead`.

### Control and closing

| Method                                                                         | Description                                                                                                                    |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------ |
| `Ping(ctx) error`                                                              | Sends a ping and waits for the pong. On a client connection, a goroutine must be calling `Read`, or the pong is never received |
| `Close(code, reason) error`                                                    | Sends a close frame, waits up to 5 s for the peer's close frame, then closes                                                   |
| `CloseNow() error`                                                             | Closes directly without the handshake                                                                                          |
| `SetHeartbeat` / `EnableHeartbeat` / `DisableHeartbeat` / `GetHeartbeatStatus` | See [Configure heartbeats](../how-to/heartbeat.md)                                                                             |

### Other

| Member                         | Description                                                                                                                    |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------ |
| `Metadata *Metadata`           | A locked `map[string]string` per connection for the upper layer to store data; `Set`, `Get`, `Delete`, `Has`, `Count`, `Clear` |
| `Subprotocol()`                | The negotiated subprotocol                                                                                                     |
| `RemoteAddr()` / `LocalAddr()` | Addresses                                                                                                                      |

## Which callbacks fire on close

| Close reason                                | `OnClose`                                    | `OnDisconnect`                |
| ------------------------------------------- | -------------------------------------------- | ----------------------------- |
| Peer sends a close frame                    | Fires                                        | Fires                         |
| Peer disconnect, read error, protocol error | —                                            | Fires                         |
| Heartbeat timeout                           | —                                            | Fires                         |
| Message callback returns an error           | —                                            | Fires (after `OnError` fires) |
| Local call to `Close` / `CloseNow`          | Fires if the peer replies with a close frame | Fires                         |

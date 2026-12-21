# Changes

English | [中文](CHANGES_zh.md)

## Unreleased

Based on `a4f480d`.

### Added

- `Conn.WriteFrame` / `WriteFrames`: write pre-encoded server frames, in a single system call on the fast path.
- `Conn.WriteParts`: write one message made of multiple parts without concatenating them first.
- `Conn.WriteFrameBatch`: write multiple messages in a single system call.
- `AppendServerFrame`: encode an unmasked server frame.
- `Conn.SetWriteDeadline`: sets the deadline directly on the underlying socket.
- `AcceptOptions.Init` / `DynamicPools.Init`: run synchronously before the read loop starts.
- `pool.WithBufferSize`: sets the read and write buffer size of a `RingPool`.
- `RingPool.Close`: stops the timer shards that have been started.
- `Conn.ReadOwnedByEventLoop` and `ErrEventLoopOwnsRead`: calling `Read` on a server event connection now returns an explicit error.

### Changed

- **Module path is now `github.com/heyehang/blazewave/v2`**: Go requires the major version in the module path for v2 and later. Update imports to `github.com/heyehang/blazewave/v2`; the package name is still `blazewave`. The `v2.0.0` tag was published with the old path and cannot be used, so the first usable version is `v2.0.1`.
- **Callback registration is now copy-on-write**: dispatch only atomically reads a snapshot, with zero allocations when there is no middleware (24.8 ns, 1 allocation → 4.4 ns, 0). `event.go` is shared by both sides, and `event_js.go` is removed.
- **Removed the per-connection `timeoutLoop` goroutine**: read and write timeouts now use `context.AfterFunc`, and the read side registers a given ctx only once.
- **Heartbeat is now a state machine**: the timer callback only makes decisions, and the ping is written in a temporary goroutine. Connections no longer get an extra long-lived goroutine.
- **Server write buffers are borrowed on demand**: with a write pool, a buffer is borrowed only on the generic write path. Heap for 4096 connections drops from 132 MB to 89 MB.
- **`RingPool` shards are allocated on first use** instead of allocating all shards at startup.
- `plainMu` is now a channel lock that can be interrupted by a ctx.

### Fixed

- The read loop started before `Accept` returned, so registrations the upper layer made after the return were not visible to the first messages to arrive (solved by the new `Init`).
- A write stuck on a slow peer made ping, pong and close wait indefinitely.
- The forced 5 s timeout on control frames required a long-lived `timeoutLoop` per connection; the heartbeat waited for the pong synchronously inside the timer callback, so one slow peer held up every heartbeat in the same shard; and healthy connections were killed when `interval > timeout`.
- The handshake could drop bytes already buffered by `net/http`.
- `close()` could return a buffer that was still being written to the pool.
- Creating a reader/writer wasted one 8 KiB allocation.
- When many connections shared one cancelable ctx, every frame read contended for the ctx's lock.
- `nextPowerOfTwo` doubled values that were already powers of 2.
- `export_test_internal.go` was not a `_test.go` file, so it exported test helpers such as `NewConn`, `NewConnConfig` and `NewCompressionOptions` into the public API. It is renamed to `export_internal_test.go`.
- `BenchmarkAccept` used `Close` in every iteration and waited out the full close handshake timeout (5 s), so its results were meaningless. It now uses `CloseNow`, and the duplicate `BenchmarkAcceptOverhead` is removed.
- `examples/shared-mascot` checked for `ErrConnectionClosed`, `ErrBrokenPipe` and `ErrWriteBrokenPipe`, which are never returned. It now checks `IsNetworkClosed(err) || errors.Is(err, syscall.EPIPE)`.
- Added the ISC license notice from upstream nhooyr/websocket; see [NOTICE](NOTICE).

### Known issues

- On native platforms, client message callbacks (`OnTextMessage`, `OnBinaryMessage`, `OnPing`, `OnPong`) are not called. Clients must use `Read`.
- Most error values in `errors.go` are never returned; see [Errors](docs/reference/errors.md#errors-that-are-declared-but-currently-never-returned).
- `Conn.WriteControl` is an exported method, but its parameter type `opcode` is unexported, so it cannot be called from outside the package.

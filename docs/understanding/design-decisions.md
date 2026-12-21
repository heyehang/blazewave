# Design trade-offs

English | [中文](../zh/understanding/design-decisions.md)

This page covers what BlazeWave changed relative to upstream [nhooyr/websocket](https://github.com/nhooyr/websocket) and why. Upstream is released under the ISC license. Frame encoding and decoding, masking, handshake validation, permessage-deflate and the WASM implementation are largely carried over from upstream.

## The server's event read loop owns reads exclusively

**Upstream**: the caller loops over `Read` itself.

**BlazeWave**: after `Server` accepts a connection, it starts a read goroutine for it that reads complete messages and calls callbacks; the caller can no longer `Read` that connection.

**Reason**: servers are almost always written as "one read loop per connection, dispatching by type". Moving this into the library lets the library reuse the read buffer (`eventReadBuf`), handle control frames directly in the read goroutine, and guarantee that `OnDisconnect` fires only once when the connection closes.

**Cost**: message callbacks for the same connection run serially, so a blocking callback blocks reads on that connection. Clients still use the `Read` model, and client message callbacks currently do not fire on native platforms.

## Buffer pools and shared timers are optional

**Choice**: read and write buffers can be borrowed from a `pool.Pool`; `RingPool` shards the pools and timers and allocates them only on first use. Heartbeats can be scheduled on a shared min-heap timer.

**Reason**: with few connections, per-connection allocation is simplest; at tens or hundreds of thousands of connections, buffers and timer goroutines are the main overhead. Making this optional means small services do not need to care, and large services can tune as needed.

**Server write buffers are borrowed on demand**: the direct-write fast path does not use `bw`, so with a write pool `bw` is borrowed temporarily only on the generic write path (control frames, writes with a ctx, compression). This drops the heap for 4096 connections from 132 MB to 89 MB.

## Server writes go straight to the socket

**Choice**: uncompressed server writes without a deadline build the frame directly and write it with one `write`, without going through `bufio.Writer`. In addition, `WriteFrame(s)` writes pre-encoded frames, and `WriteParts` / `WriteFrameBatch` write multi-part and multiple messages.

**Reason**: in a broadcast, the same message must be written to thousands of connections. Server frames need no masking, so they can be encoded once and written directly to each connection, saving per-connection framing and copying.

**Cost**: the fast path cannot use ctx for timeouts; it can only use `SetWriteDeadline` to set a socket deadline.

## Timeouts use `context.AfterFunc`, and heartbeats do not occupy goroutines

**Upstream**: one `timeoutLoop` goroutine per connection handles read and write timeouts.

**BlazeWave**: read and write timeouts are registered with `context.AfterFunc` and run only on expiry; the read side registers a given ctx only once. Heartbeats are decided by the shared timer callback, and pings are written in temporary goroutines.

**Reason**: each extra long-lived goroutine per connection means one more stack. The heartbeat callback does no network waiting, so one stuck peer does not delay heartbeats for other connections on the same shard. Previously, the heartbeat waited for the pong synchronously inside the timer callback and also killed healthy connections when `interval > timeout`; it is now a state machine.

## The write lock can be interrupted by ctx

**Choice**: `plainMu`, shared by all writes, is a channel lock; waiting for it can be canceled by a ctx or interrupted by the connection closing.

**Reason**: with a plain mutex, one write stuck on a slow peer makes heartbeat pings, pong replies and close frames wait indefinitely. With a channel lock, control frames wait for the lock with a 5 s timeout and close the connection on timeout, and closing in turn unblocks the stuck write. Uncontended, each lock and unlock costs about 50 ns more, which is negligible.

## Callback registration is copy-on-write

**Choice**: registering a callback or middleware rebuilds an immutable snapshot, with middleware wrapped at that point; dispatch only atomically reads the snapshot.

**Reason**: registration happens at startup, while dispatch happens on every message. Previously, every dispatch created a new `EventArgs` and rewrapped the middleware closures (24.8 ns, 1 allocation); now, without middleware, it takes 4.4 ns with zero allocations.

## Initialize the connection before the read loop starts

**Choice**: `AcceptOptions.Init` / `DynamicPools.Init` run synchronously before the read loop starts.

**Reason**: the read loop has already started before `Accept` returns. If the upper layer registers the connection only after `Accept` returns, the first messages to arrive cannot find the registration and are dropped; and if the connection disconnects before registration, the disconnect callback cannot find it, after which it gets registered anyway, causing a leak. Pulse ran into both problems.

## Not done yet: event-driven reads

One blocking read goroutine per connection is Go's standard model, with simple code and low latency. Beyond 500k connections, stacks and read buffers become the main memory cost. The planned next step is to wait for readability with epoll / kqueue and borrow a goroutine and buffer only when data is available.

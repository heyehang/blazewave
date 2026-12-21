# Options

English | [中文](../zh/reference/options.md)

## Server: `NewServer(opts ...ServerOptions)`

| Option                                       | Default                                                              | Description                                                                                         |
| -------------------------------------------- | -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `WithServerSubprotocols([]string)`           | None                                                                 | Supported subprotocols, negotiated with the client in order                                         |
| `WithServerOriginPatterns([]string)`         | Same origin only                                                     | Origin host patterns allowed for cross-origin requests, matched with `path.Match`, case-insensitive |
| `WithServerInsecureSkipVerify(bool)`         | `false`                                                              | Skips Origin verification. Prefer `OriginPatterns`                                                  |
| `WithServerCompressionMode(CompressionMode)` | `CompressionDisabled`                                                | permessage-deflate; with compression enabled, the direct-write fast path is not used                |
| `WithServerCompressionThreshold(int)`        | `CompressionContextTakeover` 128, `CompressionNoContextTakeover` 512 | Messages smaller than this many bytes are not compressed                                            |
| `WithServerReaderPool(*pool.Pool)`           | None; each connection allocates its own 4 KiB                        | Read buffer pool                                                                                    |
| `WithServerWriterPool(*pool.Pool)`           | None; each connection holds 4 KiB for its lifetime                   | Write buffer pool; with a pool, the server borrows temporarily only on the generic write path       |
| `WithServerHeartbeatInterval(time.Duration)` | 0 (disabled)                                                         | Heartbeat interval                                                                                  |
| `WithServerHeartbeatTimeout(time.Duration)`  | 0                                                                    | Heartbeat timeout                                                                                   |
| `WithServerHeartbeatTimer(*timer.Timer)`     | None; one timer per connection                                       | Shared heartbeat timer                                                                              |

`Server` embeds `*Event`, so callbacks are registered directly on `server`.

## `AcceptOptions` and `DynamicPools`

`Server.Accept` uses the options given at construction. `Server.AcceptWithPools(w, r, *DynamicPools)` can override them for this one connection:

| Field                            | Description                                                                    |
| -------------------------------- | ------------------------------------------------------------------------------ |
| `ReaderPool pool.BufferPool`     | Read buffer pool                                                               |
| `WriterPool pool.BufferPool`     | Write buffer pool                                                              |
| `HeartbeatTimer timer.TimerPool` | Heartbeat timer                                                                |
| `Init func(*Conn)`               | Runs synchronously before the read loop starts. Overrides `AcceptOptions.Init` |

You can also skip `Server` and call the package-level `blazewave.Accept(w, r, *AcceptOptions)` directly. `AcceptOptions` contains fields corresponding to the server options in the table above, plus `Event *Event` and `Init func(*Conn)`.

## Client: `NewClient(opts ...ClientOptions)`

| Option                                                         | Description                                                                                            |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `WithClientHTTPClient(*http.Client)`                           | HTTP client used for the handshake; lets you customize dialing (for example, binding a source address) |
| `WithClientHTTPHeader(http.Header)`                            | Headers sent with the handshake request                                                                |
| `WithClientHost(string)`                                       | Overrides the `Host` header                                                                            |
| `WithClientSubprotocols([]string)`                             | Requested subprotocols                                                                                 |
| `WithClientCompressionMode` / `WithClientCompressionThreshold` | Same as the server                                                                                     |
| `WithClientReaderPool` / `WithClientWriterPool`                | Client read and write buffers are both held for the connection's lifetime                              |
| `WithClientHeartbeatInterval` / `Timeout` / `Timer`            | Same as the server                                                                                     |

## `core/pool`

| API                                             | Description                                                               |
| ----------------------------------------------- | ------------------------------------------------------------------------- |
| `NewPool(bufNum, bufSize int) *Pool`            | Free list of fixed-size buffers; allocates another batch when it runs out |
| `NewRingPool(opts ...Option) *RingPool`         | Sharded read pools, write pools and timers, allocated on first use        |
| `WithBufferSize(reader, writer int)`            | Read and write buffer sizes; `<= 0` keeps the default 8192                |
| `RingPool.Reader(i)` / `Writer(i)` / `Timer(i)` | Gets shard `i` (modulo the shard count)                                   |
| `RingPool.Close()`                              | Stops all timer shards                                                    |

By default, `RingPool` has 32 shards, 32 8192-byte buffers per read or write shard, and a capacity of 2048 per timer shard.

## `core/timer`

`NewTimer(capacity int) *Timer`: a min-heap + one goroutine, implementing `TimerPool` (`Add`, `Set`, `Del`, `Stop`).

## Fixed values

| Value       | Description                                                                                            |
| ----------- | ------------------------------------------------------------------------------------------------------ |
| 32768 bytes | Default read limit per message; change it with `Conn.SetReadLimit`                                     |
| 5 s         | Write timeout for control frames (ping, pong, close), and the timeout for reading a control frame body |
| 5 s         | How long `Close` waits for the peer's close frame                                                      |
| 15 s        | Upper bound on waiting for internal goroutines to exit on close                                        |

# BlazeWave

[![Go Reference](https://pkg.go.dev/badge/github.com/heyehang/blazewave/v2.svg)](https://pkg.go.dev/github.com/heyehang/blazewave/v2)
[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go&logoColor=white)](https://golang.org)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE.txt)

English | [中文](README_zh.md)

BlazeWave is an event-driven WebSocket library for Go, built for servers that hold many connections.

## Install

```sh
go get github.com/heyehang/blazewave/v2
```

> [!NOTE]
> BlazeWave is derived from [nhooyr/websocket](https://github.com/nhooyr/websocket) (now [coder/websocket](https://github.com/coder/websocket)) under the ISC license; see [NOTICE](NOTICE).
> For sessions, a binary protocol and broadcast, use [BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse), which is built on it.

## Highlights

- Event-driven server: `Accept` returns immediately and a read goroutine delivers whole messages to your [handlers](docs/reference/conn-and-events.md)
- Copy-on-write handler registration with middleware; dispatch without middleware does not allocate (about 4.4 ns)
- `Init` hook that runs before the read loop starts, so per-connection state is ready for the first message
- Server write fast path: an uncompressed message is one `write` system call
- [Pre-encoded frames](docs/how-to/write-prebuilt-frames.md): encode once with `AppendServerFrame`, send with `WriteFrame`, `WriteFrames` or `WriteFrameBatch`
- [Buffer pools](docs/how-to/buffer-pools.md): sharded read and write pools, with write buffers borrowed only when needed
- [Heartbeat](docs/how-to/heartbeat.md) on a shared timer, with no goroutine per connection
- First class [context.Context](https://blog.golang.org/context) support for reads and writes
- Close handshake, `CloseNow` and a `CloseRead` helper for write-only connections
- [net.Conn](https://pkg.go.dev/github.com/heyehang/blazewave/v2#NetConn) wrapper and per-connection `Metadata`
- [RFC 7692](https://tools.ietf.org/html/rfc7692) permessage-deflate compression
- WebSocket masking in amd64 and arm64 assembly
- No third-party runtime dependencies
- Client compiles to Wasm

## Roadmap

- [ ] Call client message handlers on native platforms (clients use `Read` for now)
- [ ] Clean up the error values in `errors.go` that are never returned
- [ ] Make `Conn.WriteControl` callable outside the package (its `opcode` parameter type is unexported)
- [ ] Capacity benchmarks over TCP on Linux hardware, and side-by-side comparisons with other libraries
- [ ] Tagged release

## Examples

For a full stack example, see the [chat example](examples/chat/). Run the examples from the `examples` directory and open <http://localhost:8888>; both listen on 8888, so run one at a time.

| [Chat](examples/chat/) | [Shared mascot](examples/shared-mascot/) |
| --- | --- |
| ![Chat demo](examples/chat/static/chat_example.gif) | ![Shared mascot demo](examples/shared-mascot/static/mascot.gif) |
| `cd examples && go run ./chat` | `cd examples && go run ./shared-mascot` |
| Group chat with an online user list and join and leave notices | Many users drag one Go mascot and see the same position live |

### Server

```go
server := blazewave.NewServer()

server.OnTextMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
	// payload is reused by the next message; copy it if you keep it.
	return conn.Write(ctx, blazewave.MessageText, payload)
})

http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
	// Accept returns immediately. The read loop owns the connection,
	// so do not Close it when the handler returns.
	if _, err := server.Accept(w, r); err != nil {
		log.Printf("accept: %v", err)
	}
})
log.Fatal(http.ListenAndServe(":8080", nil))
```

### Client

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

conn, _, err := blazewave.NewClient().Dial(ctx, "ws://localhost:8080/ws")
if err != nil {
	// ...
}
defer conn.CloseNow()

err = conn.Write(ctx, blazewave.MessageText, []byte("hello"))
if err != nil {
	// ...
}

_, payload, err := conn.Read(ctx)
if err != nil {
	// ...
}
log.Printf("got %s", payload)

conn.Close(blazewave.StatusNormalClosure, "")
```

The full walkthrough is in the [quick start](docs/start/quickstart.md).

## Comparison

### coder/websocket

BlazeWave started from [nhooyr/websocket](https://github.com/nhooyr/websocket), now maintained as [coder/websocket](https://github.com/coder/websocket). Framing, masking, handshake checks, permessage-deflate and the Wasm client are largely inherited.

Advantages of coder/websocket:

- Mature, widely used and maintained by Coder
- Minimal API: you call `Read` in your own goroutine
- Public [wsjson](https://pkg.go.dev/github.com/coder/websocket/wsjson) helpers (BlazeWave keeps its copy internal)

Advantages of BlazeWave:

- Event-driven server with handlers and middleware
- Buffer pools and a shared heartbeat timer to cut per-connection memory and goroutines
- Pre-encoded frames and a one-syscall server write path for broadcasting the same message
- Masking in assembly

See [design decisions](docs/understanding/design-decisions.md) for what changed and why.

### gobwas/ws and lesismal/nbio

[gobwas/ws](https://github.com/gobwas/ws) and [lesismal/nbio](https://github.com/lesismal/nbio) target very high connection counts with lower-level or epoll-based APIs. BlazeWave still runs one read goroutine per connection on top of `net/http`, and it has not been benchmarked side by side with them.

## Performance

BlazeWave has no standalone capacity numbers yet. As the transport under Pulse, the server-side knee is about 400k–610k deliveries/s on 4 cores, and 200k connections cost about 15 KiB of Go heap plus stack each (Apple M1 Max, Unix socket). See [performance](docs/understanding/performance.md) and [benchmarks](bench/README.md).

## Documentation

| | |
| --- | --- |
| [Quick start](docs/start/quickstart.md) | Server and client |
| [How-to guides](docs/README.md) | Buffer pools and shared timers, heartbeat, pre-encoded frames, load tests |
| [Reference](docs/reference/options.md) | Options, connection and events, errors |
| [Understanding](docs/understanding/architecture.md) | Architecture and sequences, data structures, performance, design decisions |
| [Changes](CHANGES.md) | Changes, fixes, known issues |

## License

[Apache 2.0](LICENSE.txt). Upstream code is under the ISC license; see [NOTICE](NOTICE).

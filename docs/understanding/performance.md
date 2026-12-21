# Performance characteristics

English | [中文](../zh/understanding/performance.md)

This page covers what determines BlazeWave's performance. The data comes from an Apple M1 Max, macOS 15.8, Go 1.27.4.

**BlazeWave does not yet have standalone capacity data** (per-core throughput, handshake rate and idle connection memory have not been measured separately), and it has not been compared with other libraries on the same machine. The capacity numbers below come from load tests of the upper-layer [Pulse](https://github.com/heyehang/blazewave-pulse/blob/main/docs/understanding/performance.md), in which BlazeWave is the transport layer.

## Writes: one system call

When the conditions are met (uncompressed, ctx has no `Done`), server writes use the direct-write fast path:

- Frames up to 514 bytes are assembled on the stack; larger ones borrow from process-wide tiered buffers (1 KiB – 2 MiB, 12 tiers).
- One message is one `write` system call, without going through `bufio.Writer`.
- `WriteFrames` / `WriteFrameBatch` copy multiple frames into one buffer and use one system call.

In the Pulse load tests, about 75% of server CPU is spent in write system calls, while user-space code in Pulse and BlazeWave combined is under 2%. In other words, the upper bound of the write path is essentially set by the kernel, and further gains must come from reducing the number of system calls (frame coalescing).

## Reads: one goroutine per connection

The server has one read goroutine per connection, blocked on reading the frame header while the Go runtime's netpoller waits for readiness. A complete message is read into the connection's `eventReadBuf`, and then the callback is called.

- Read-side timeouts use `context.AfterFunc`, which does not occupy a goroutine, and a given ctx is registered only once. When many connections share one cancelable ctx, every frame read used to contend for the ctx's lock; it no longer does: with 64 connections sharing a ctx, each read dropped from 2.15 µs to about 0.8–1 µs.
- The server read loop uses `context.Background()` and does no timeout registration at all.

## Event dispatch

| Scenario                   | Per dispatch | Allocations        |
| -------------------------- | ------------ | ------------------ |
| 1 callback, no middleware  | 4.4 ns       | 0                  |
| 3 callbacks, no middleware | 8.6 ns       | 0                  |
| 3 callbacks, 2 middleware  | 29.6 ns      | 80 B, 1 allocation |

The callback list is an immutable copy-on-write snapshot, and dispatch performs one atomic read. Middleware is wrapped at registration time, so no closures are built at dispatch time.

## Per-connection memory

A server connection holds the following for its lifetime:

| Item                                          | Size                                                      |
| --------------------------------------------- | --------------------------------------------------------- |
| Read goroutine stack                          | About 4 KiB                                               |
| Read buffer `br`                              | The pool's buffer size, or 4 KiB                          |
| Write buffer `bw`                             | 0 with a write pool (borrowed on demand); otherwise 4 KiB |
| `eventReadBuf`                                | The size of the largest message received                  |
| `Conn` structure, `Metadata`, heartbeat entry | Not measured separately                                   |

With Pulse using a 4 KiB read pool and lazily borrowed write buffers, 200k connections measured 10.9 KiB of Go heap per connection (including the Pulse session and the retained handshake request) plus 4.0 KiB of stack. Before write buffers became lazily borrowed, the heap for 4096 connections was 132 MB; afterwards it was 89 MB.

Heartbeats add no long-lived goroutines: with a shared timer, all connections share one shard goroutine, and pings are written in temporary goroutines. With 1024 connections there are 1078 goroutines with heartbeats enabled and 1040 with heartbeats disabled.

## Cost of locks

All writes share one channel lock, `plainMu`, that can be interrupted by a ctx. Uncontended lock and unlock take about 62 ns (about 14 ns for a plain mutex), which is under 1% of the roughly 6 µs of write CPU per message. In exchange, one stuck write cannot make ping, pong and close wait indefinitely.

## Microbenchmarks

| Benchmark                                                | Result             | Allocations           |
| -------------------------------------------------------- | ------------------ | --------------------- |
| `EventRead` 64 B (single-connection loopback round trip) | 54.9 µs            | 4290 B, 9 allocations |
| `EventRead` 4 KiB                                        | 72.1 µs, 56.8 MB/s | 4291 B, 9 allocations |
| `ReadSharedCtx` (64 connections sharing a ctx)           | 765 ns             | 1248 B, 8 allocations |

`EventRead` measures one local loopback round trip, mostly two system calls and goroutine wake-ups; most allocations come from the client side of the benchmark. For the raw results, see [bench/results](../../bench/results/2026-12-21-microbench.md).

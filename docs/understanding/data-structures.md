# Data structures

English | [中文](../zh/understanding/data-structures.md)

This page covers how BlazeWave's core structures relate to each other, which resources each connection holds, and which locks exist. For the sequences in which each structure is used, see [Architecture and sequence](architecture.md).

## Overview

```mermaid
classDiagram
    direction LR
    class Server {
        opts *serverOption
        *Event
        Accept(w, r) *Conn
        AcceptWithPools(w, r, pools) *Conn
    }
    class Client {
        opts *clientOption
        *Event
        Dial(ctx, url) *Conn
    }
    class AcceptOptions {
        Event *Event
        ReaderPool BufferPool
        WriterPool BufferPool
        HeartbeatTimer TimerPool
        HeartbeatInterval
        HeartbeatTimeout
        CompressionMode
    }
    class DynamicPools {
        ReaderPool BufferPool
        WriterPool BufferPool
        HeartbeatTimer TimerPool
    }
    class Event {
        textMessageHandlers []HandlerFunc
        binaryMessageHandlers []HandlerFunc
        closeHandlers / connectHandlers / disconnectHandlers
        pingHandlers / pongHandlers / errorHandlers
        mws []MiddlewareFunc
        mu RWMutex
    }
    class Conn {
        rwc safeRWC
        client bool
        br *bufio.Reader
        bw *bufio.Writer
        brBuf / bwBuf *pool.Buffer
        readMu / writeFrameMu *mu
        plainMu *mu
        msgReader *msgReader
        msgWriter *msgWriter
        closed chan
        closedFlag *atomic.Bool
        event *Event
        eventReadOwned atomic.Bool
        eventReadBuf []byte
        heartbeatTimer TimerPool
        heartbeatTimerData *TimerData
        Metadata *Metadata
    }
    class msgReader {
        fin bool
        payloadLength int64
        limitReader *limitReader
        flateReader / dict
    }
    class msgWriter {
        mu *mu
        writeMu *mu
        opcode
        flateWriter
    }
    class Pool {
        freeList *Buffer
        bufNum / bufSize
        Get() *Buffer
        Put(b)
    }
    class RingPool {
        readers []lazyPool
        writers []lazyPool
        timers []lazyTimer
        Reader(i) *Pool
        Writer(i) *Pool
        Timer(i) *Timer
    }
    class Timer {
        timers []*TimerData  min-heap
        free *TimerData
        signal *time.Timer
        Add / Set / Del
    }
    class TimerData {
        expire time
        fn func()
        index int
    }
    class Metadata {
        data map[string]string
        mu RWMutex
    }

    Server --> AcceptOptions : opts.AcceptOptions
    Server *-- Event : embedded, same instance written into AcceptOptions.Event
    Client *-- Event
    AcceptOptions --> Event
    DynamicPools ..> AcceptOptions : AcceptWithPools overrides pools per connection
    Server ..> Conn : created by accept
    Client ..> Conn : created by dial
    Conn --> Event : shared, the same one for all connections
    Conn *-- msgReader
    Conn *-- msgWriter
    Conn *-- Metadata
    Conn --> Pool : brBuf / bwBuf borrowed from pool, returned on close
    Conn --> Timer : heartbeat entry on the shared heap
    Timer *-- TimerData
    RingPool *-- Pool : one per shard, allocated on first use
    RingPool *-- Timer : one per shard, goroutine started on first use
```

Key points:

- **`Event` is globally shared.** A `Server` has exactly one `Event`, and all connections it accepts point to it. Registration (`OnXxx` / `Use`) is copy-on-write: an immutable snapshot is rebuilt under `Event.mu`, with middleware wrapped at that point; dispatch only atomically reads the snapshot, without locking. Without middleware, the strongly typed callbacks are called directly with no allocation; with middleware, each dispatch allocates one `EventArgs`. Registering after connections are established is also safe and applies to subsequent events.
- **Read buffers are held per connection; server write buffers are borrowed on demand.** With a `ReaderPool` configured, the `pool.Buffer` behind `br` is borrowed from the pool, held for as long as the connection is alive, and returned in `close()`. With a `WriterPool` configured on the server, `bw` is not held for the connection's lifetime and is borrowed temporarily only on the generic write path. Without pools, `br` and `bw` each allocate 4 KiB and hold it for the connection's lifetime. `RingPool` defaults to 32 shards with 32 8 KiB buffers per shard; a shard is allocated only on its first use, and `Pool.grow` allocates another batch when it runs out.
- **The timer is a shared min-heap.** Each connection has one `TimerData` on the heap of some `Timer` shard, and each shard has only one goroutine. Without a shared timer, `armHeartbeatLocked` calls `NewTimer(1)` for that connection alone, adding one goroutine per connection.
- **`Metadata` is side storage for the upper layer.** BlazeWave itself does not read it; Pulse uses it to store `sessionKey`, mapping a `Conn` back to its `Session`.

## Resources held per connection

| Resource             | Server (with `Event`)                                                                                                                                                                                                                                                                  | Client                                                |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| goroutine            | 1 event read loop (`startReadLoop`, blocked on reading frame headers)                                                                                                                                                                                                                  | 0 (driven by the caller's `Read`)                     |
| Read buffer `br`     | Held for the lifetime. Uses a pool buffer with a read pool (`RingPool` default 8 KiB), otherwise 4 KiB                                                                                                                                                                                 | Same as server                                        |
| Write buffer `bw`    | Lazily borrowed with a write pool: borrowed only during `writeFrame` (control frames, writes with a ctx, compression, fragmentation) and returned once the write is done and flushed; the direct-write fast path does not use it. Without a write pool, 4 KiB is held for the lifetime | Held for the lifetime (masking needs the `bw` buffer) |
| Event read buffer    | `eventReadBuf`, grows to the largest message received and never shrinks                                                                                                                                                                                                                | None                                                  |
| Control frame buffer | `readControlBuf [125]byte`, embedded in `Conn`                                                                                                                                                                                                                                         | Same as server                                        |
| Heartbeat            | One `TimerData` on the shared heap; sending a ping starts a temporary goroutine that exits once the write finishes                                                                                                                                                                     | Same as server                                        |
| Read/write timeouts  | `context.AfterFunc`, which does not occupy a goroutine. The read side registers a given ctx only once and reuses it across consecutive reads, removing it when the ctx changes or the connection closes; a ctx canceled between two reads does not close the connection                | Same as server                                        |
| `Metadata`           | One map + a read-write lock                                                                                                                                                                                                                                                            | Same as server                                        |

In total, a server connection holds one read buffer, the stack of one read goroutine (measured at about 4 KiB), an `eventReadBuf` sized to the largest inbound message, and the `Conn` itself. With Pulse using a 4 KiB read pool and lazily borrowed write buffers, 200k connections measured about 10.9 KiB of Go heap per connection (including the Pulse session and the handshake request) plus 4.0 KiB of stack; see [Performance characteristics](performance.md#per-connection-memory).

## Locks

| Lock                    | Type              | What it protects                                                                                                                                         | Interruptible by ctx                                                                            |
| ----------------------- | ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `readMu`                | Channel lock `mu` | Only one reader reads frames at a time                                                                                                                   | Yes (`lock(ctx)`; also returns when the connection closes)                                      |
| `msgWriter.mu`          | Channel lock      | Exclusive writer for one message from `reset` to `Close`                                                                                                 | Yes                                                                                             |
| `msgWriter.writeMu`     | Channel lock      | A single `Write` / `Close` call                                                                                                                          | Yes                                                                                             |
| `plainMu`               | Channel lock `mu` | Shared by all writes: the fast path, `WriteFrame(s)`, and the entry to `writeFrame`                                                                      | Yes (`writeFrame` uses the caller's ctx; the fast path returns only when the connection closes) |
| `writeFrameMu`          | Channel lock      | Writing the frame header and body into `bw` inside `writeFrame`                                                                                          | Yes                                                                                             |
| `bwMu`                  | `Mutex`           | Borrowing and returning `bwBuf`, and `bwBusy`; while a frame is being written, `close()` does not return the buffer, and the writer returns it when done | —                                                                                               |
| `readArmMu`             | `Mutex`           | The read side's registered `AfterFunc` and its ctx                                                                                                       | —                                                                                               |
| `closeStateMu`          | `RWMutex`         | `closeSentErr` / `closeReceivedErr`                                                                                                                      | —                                                                                               |
| `closeMu` + `closeOnce` |                   | `close()` runs only once                                                                                                                                 | —                                                                                               |
| `heartbeatMu`           | `Mutex`           | Heartbeat configuration, `heartbeatPingAt` / `heartbeatPending`, `heartbeatTimerData`                                                                    | —                                                                                               |
| `activePingsMu`         | `Mutex`           | Table of pongs awaited by `Ping`                                                                                                                         | —                                                                                               |
| `Event.mu`              | `Mutex`           | Serializes registration only; dispatch reads the atomic snapshot `Event.snap` without locking                                                            | —                                                                                               |
| `Timer.mu`              | `Mutex`           | The min-heap and free list; released before running callbacks                                                                                            | —                                                                                               |

Lock order: `msgWriter.mu` → `msgWriter.writeMu` → `plainMu` → `writeFrameMu`. The fast path takes only `plainMu`.

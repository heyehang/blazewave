# Architecture and sequence

English | [中文](../zh/understanding/architecture.md)

This page covers which files make up BlazeWave and which paths the handshake, reads, writes, heartbeats and closing take. It describes only the non-WASM implementation (`//go:build !js`); `ws_js.go` is a separate implementation for browsers. For the fields of each structure, per-connection resources and locks, see [Data structures](data-structures.md). For sessions and broadcast in the upper layer, see [Pulse architecture](https://github.com/heyehang/blazewave-pulse/blob/main/docs/understanding/architecture.md).

## File map

| File                               | Responsibility                                                                                                                                       |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `server.go` / `client.go`          | `Server` and `Client`, each embedding one `*Event`; they put the `Event`, buffer pools and heartbeat parameters into `AcceptOptions` / `DialOptions` |
| `accept.go` / `dial.go`            | Handshake: validate the request, Hijack (server) or send the HTTP Upgrade (client), build the `bufio` reader and writer, call `newConn`              |
| `conn.go`                          | The `Conn` structure, `newConn`, the server event read loop `startReadLoop`, `close()`, `armTimeout`, `Ping`, the channel lock `mu`                  |
| `read.go`                          | `Reader` / `Read`, `readLoop` (reads frame headers, handles control frames), `msgReader` (fragments, decompression, length limit)                    |
| `write.go`                         | `Write` / `WriteParts` / `WriteFrame` / `WriteFrames` / `WriteFrameBatch`, `msgWriter`, the generic `writeFrame`, the fast path `writePlain*`        |
| `close.go`                         | `Close` (close handshake), `CloseNow`, `waitGoroutines`                                                                                              |
| `heartbeat.go`                     | The heartbeat state machine `heartbeatStep`, asynchronous ping                                                                                       |
| `event.go`                         | `Event`: callback slices for each event type, middleware, dispatch functions                                                                         |
| `frame.go` / `mask*.go`            | Frame header encoding and decoding, masking (including amd64 / arm64 assembly)                                                                       |
| `framebuf.go`                      | Process-wide tiered frame buffers `defaultFrameBufs` (1 KiB – 2 MiB, 12 tiers)                                                                       |
| `compress.go` / `conn_compress.go` | permessage-deflate                                                                                                                                   |
| `core/pool`                        | `Pool` (free list of fixed-size buffers), `RingPool` (read pools, write pools and timers lazily initialized per shard)                               |
| `core/timer`                       | `Timer`: a min-heap + one goroutine, shared by many connections                                                                                      |
| `metadata.go`                      | `Metadata`: a locked `map[string]string` per connection                                                                                              |

## Sequence

### Server handshake: `Server.Accept` / `AcceptWithPools`

```mermaid
sequenceDiagram
    autonumber
    participant H as HTTP handler
    participant S as Server
    participant A as accept()
    participant C as Conn
    participant RL as Read loop goroutine
    participant T as Timer shard
    participant E as Event

    H->>S: AcceptWithPools(w, r, pools)
    S->>A: accept(w, r, opts with pools overridden)
    A->>A: verifyClientRequest / authenticateOrigin
    A->>A: Write 101 response headers, Hijack to get netConn
    A->>A: initAcceptReaderWriter: borrow brBuf from pool to build br (first attach bytes already buffered by net/http), bw borrows no buffer
    A->>C: newConn(connConfig)
    C->>C: Wrap safeRWC, build readMu/writeFrameMu/msgReader/msgWriter
    C->>C: Has Event and is server: eventReadOwned = true
    C->>H: opts.Init(c) (if set, runs synchronously, no messages are dispatched yet)
    C-)RL: go startReadLoop()
    C->>T: initHeartbeat: Timer.Add(interval, onHeartbeat)
    C->>E: handleConnect (runs OnConnect callbacks synchronously)
    C-->>A: *Conn
    A-->>H: *Conn (returns immediately)
    Note over H,C: The connection stays alive after the handler returns, owned by the read loop.<br/>Do not defer Close in the handler
```

Note: the read loop starts inside `newConn`, before `Accept` returns. Initialization the caller does after `Accept` returns (for example, writing keys into `Metadata`) is not guaranteed to be visible to the first messages to arrive or to the callback for an immediate disconnect. For this kind of initialization, use `AcceptOptions.Init` or `DynamicPools.Init`, which runs synchronously before the read loop starts (regression test `TestAcceptInitRunsBeforeReadLoop`). Pulse uses it to register sessions before the read loop starts.

### Client handshake: `Client.Dial`

```mermaid
sequenceDiagram
    autonumber
    participant U as Caller
    participant Cl as Client
    participant D as dial()
    participant C as Conn

    U->>Cl: Dial(ctx, url)
    Cl->>D: dial(ctx, url, DialOptions)
    D->>D: Generate Sec-WebSocket-Key, send HTTP Upgrade
    D->>D: verifyServerResponse (subprotocol, extensions)
    D->>D: initDialReaderWriter(rwc)
    D->>C: newConn(client=true)
    Note over C: Clients do not set eventReadOwned,<br/>startReadLoop returns immediately
    C->>C: initHeartbeat, handleConnect
    C-->>U: *Conn
    U->>C: Read(ctx) / Write(ctx, ...)
```

Client message callbacks (`OnTextMessage` and so on) are not called on native platforms; messages must be retrieved with `Read`. `OnConnect` / `OnDisconnect` do fire.

### Server event read loop

```mermaid
sequenceDiagram
    autonumber
    participant RL as startReadLoop
    participant R as reader / readLoop
    participant BR as br (bufio)
    participant E as Event
    participant W as writeControl

    loop Each message
        RL->>R: readOwned(Background, owner=true)
        R->>R: readMu.lock
        loop Until a data frame
            R->>BR: readFrameHeader
            alt ping
                R->>BR: Read control frame body into readControlBuf (5s timeout)
                R->>E: handlePing(payload copy)
                R->>W: writeControl(opPong)
            else pong
                R->>R: updateLastPongTime, wake activePings
                R->>E: handlePong
            else close
                R->>E: handleClose(code, reason)
                R->>W: Reply with a close frame if none sent yet
                R->>R: close(), return CloseError
            else text / binary
                R->>R: updateLastPongTime (data also counts as alive)
            end
        end
        R->>R: msgReader.reset(h), readMu.unlock
        R-->>RL: (type, msgReader)
        RL->>RL: consumeEventPayload: read into eventReadBuf in 4 KiB steps (limited by SetReadLimit)
        RL->>E: handleMessage(type, payload)
        E->>E: Wrap each callback in middleware, then call it
        alt Read error or callback returns an error
            RL->>E: handleError (only for callback errors)
            RL->>RL: close(), loop exits
        end
    end
```

- The read loop uses `context.Background()`, so `prepareRead` returns immediately without registering a timeout; only reading a control frame body has a 5 s timeout.
- The `payload` passed to callbacks points into `eventReadBuf` and is overwritten by the next message. A callback that needs to keep it must copy it first.
- The pong reply is written synchronously in the read loop: when the write side is occupied, the read loop waits on `plainMu`, for at most the 5 s control frame timeout, after which the connection is closed.
- When an `OnPing` / `OnPong` callback returns an error, it is treated as a read error: no pong is sent, the connection is closed directly, and `OnError` does not fire.
- On a read error (including a message exceeding `SetReadLimit`), the connection is closed directly and `OnError` does not fire. `OnError` fires only when a message callback returns an error.

### Write path

```mermaid
flowchart TD
    A[Write / WriteParts / WriteFrame / WriteFrames] --> B{Server and uncompressed and ctx has no Done}
    B -- yes: fast path --> C[plainMu.lock Background]
    C --> D["preparePlainWrite: flush bw first if it has leftover data"]
    D --> E{Total length ≤ 514 B}
    E -- yes --> F[Build frame in a stack array]
    E -- no --> G[Borrow a tiered buffer from defaultFrameBufs]
    F --> H[rwc.Write in one system call]
    G --> H
    H --> I["Return buffer, plainMu.unlock"]
    B -- no: generic path --> J["msgWriter.reset: msgWriter.mu.lock ctx"]
    J --> K{Compression}
    K -- no --> L[writeFrame fin=true]
    K -- yes --> M["Write into flateWriter, writeFrame fin on Close"]
    L --> N[plainMu.lock ctx → writeFrameMu.lock ctx]
    M --> N
    N --> O["armTimeout ctx: AfterFunc closes on expiry"]
    O --> O2["beginWriteBuf: server lazily borrows bwBuf"]
    O2 --> P["Write frame header into bw, client generates mask and masks each part"]
    P --> Q["Write frame body into bw, Flush on fin"]
    Q --> R["If close frame: record closeSentErr, close if peer close already received"]
    R --> S["endWriteBuf: return bwBuf if flushed or connection closed"]
```

- `WriteFrame` / `WriteFrames` accept server frames already encoded by the upper layer (Pulse's shared frames go through here); `WriteFrames` copies multiple frames into one buffer and issues one `Write`.
- Control frames (ping / pong / close) always use the generic path `writeControl`, with a built-in 5 s timeout.
- `SetWriteDeadline` sets the deadline directly on the underlying socket; Pulse's slow-write handling relies on it to unblock a blocked `Write`.

### Heartbeat

```mermaid
sequenceDiagram
    autonumber
    participant T as Timer shard goroutine
    participant C as Conn.onHeartbeat
    participant G as Temporary goroutine
    participant P as Peer
    participant RL as Read loop

    T->>C: Expiry callback (Timer.mu released before running)
    C->>C: heartbeatStep(now), holding heartbeatMu
    alt No pending ping, and ≥ interval since last ping
        C->>C: pingAt = now, pending = true
        C-)G: go sendHeartbeatPing()
        C->>T: Timer.Set(min(interval, timeout))
        G->>P: writeControl(opPing, counter)
    else Pending ping, lastPong ≥ pingAt
        C->>C: pending = false, schedule next by interval
    else Pending ping, waited the full timeout
        C->>C: handleHeartbeatFailure → CloseNow
    else Not yet due
        C->>T: Timer.Set(remaining time)
    end
    P->>RL: pong or any data frame
    RL->>RL: updateLastPongTime
```

```mermaid
stateDiagram-v2
    [*] --> WaitingForInterval: initHeartbeat / SetHeartbeat
    WaitingForInterval --> WaitingForReply: interval reached, send ping asynchronously
    WaitingForReply --> WaitingForInterval: pong or data received, lastPong ≥ pingAt
    WaitingForReply --> Failed: waited the full timeout
    WaitingForReply --> Failed: ping write failed
    Failed --> [*]: CloseNow
    WaitingForInterval --> [*]: DisableHeartbeat / close
```

The timer callback does no network waiting, so one stuck peer on a shard does not delay heartbeats for other connections.

### Closing

Active close with `Close(code, reason)`:

```mermaid
sequenceDiagram
    autonumber
    participant U as Caller
    participant C as Conn
    participant RL as Read loop
    participant P as Peer
    participant E as Event

    U->>C: Close(code, reason)
    C->>C: writeClose → writeControl(opClose), record closeSentErr
    C->>P: close frame
    C->>C: waitCloseHandshake: readMu.lock (5s)
    Note over C,RL: The server read loop holds readMu while blocked on a read
    P->>RL: Reply with close frame
    RL->>E: handleClose
    RL->>RL: close already sent: release readMu, call close()
    C->>C: close() (closeOnce)
    C->>C: closedFlag=true, close(closed), stopHeartbeat
    C->>E: handleDisconnect
    C->>C: Remove read-side AfterFunc, return brBuf / bwBuf (left to the writer if a frame is being written), rwc.Close, finalize msgWriter/msgReader
    C->>C: waitGoroutines (up to 15s)
    C-->>U: err
```

`CloseNow` skips the handshake, calling `close()` directly and then `waitGoroutines`. When the peer sends close first, the read loop replies with a close frame in `handleControl` and then calls `close()`. Read and write errors, heartbeat timeouts and `armTimeout` expiry all end up in `close()` as well. `OnClose` fires only when a close frame is received; `OnDisconnect` fires once per connection inside `close()`.

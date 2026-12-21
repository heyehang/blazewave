# 架构与时序

[English](../../understanding/architecture.md) | 中文

本页讲 BlazeWave 由哪些文件组成、握手、读、写、心跳和关闭各走什么路径。只描述非 WASM 实现（`//go:build !js`）；`ws_js.go` 是浏览器端的另一套实现。各结构的字段、每连接资源和锁见 [数据结构](data-structures.md)。上层的会话和广播见 [Pulse 架构](https://github.com/heyehang/blazewave-pulse/blob/main/docs/zh/understanding/architecture.md)。

## 文件地图

| 文件                               | 职责                                                                                                                                |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `server.go` / `client.go`          | `Server`、`Client`，各自内嵌一个 `*Event`，把 `Event`、缓冲池、心跳参数放进 `AcceptOptions` / `DialOptions`                         |
| `accept.go` / `dial.go`            | 握手：校验请求、Hijack（服务端）或发 HTTP Upgrade（客户端），建 `bufio` 读写器，调用 `newConn`                                      |
| `conn.go`                          | `Conn` 结构、`newConn`、服务端事件读循环 `startReadLoop`、`close()`、`armTimeout`、`Ping`、通道锁 `mu`                              |
| `read.go`                          | `Reader` / `Read`、`readLoop`（读帧头、处理控制帧）、`msgReader`（分片、解压、长度限制）                                            |
| `write.go`                         | `Write` / `WriteParts` / `WriteFrame` / `WriteFrames` / `WriteFrameBatch`、`msgWriter`、通用的 `writeFrame`、快速路径 `writePlain*` |
| `close.go`                         | `Close`（关闭握手）、`CloseNow`、`waitGoroutines`                                                                                   |
| `heartbeat.go`                     | 心跳状态机 `heartbeatStep`、异步 ping                                                                                               |
| `event.go`                         | `Event`：各类回调切片、中间件、分发函数                                                                                             |
| `frame.go` / `mask*.go`            | 帧头编解码、掩码（含 amd64 / arm64 汇编）                                                                                           |
| `framebuf.go`                      | 进程级分级帧缓冲 `defaultFrameBufs`（1 KiB – 2 MiB，12 级）                                                                         |
| `compress.go` / `conn_compress.go` | permessage-deflate                                                                                                                  |
| `core/pool`                        | `Pool`（固定大小缓冲的空闲链表）、`RingPool`（按分片懒初始化的读池、写池、定时器）                                                  |
| `core/timer`                       | `Timer`：最小堆 + 一个 goroutine，供多连接共享                                                                                      |
| `metadata.go`                      | `Metadata`：每连接一个加锁的 `map[string]string`                                                                                    |

## 时序

### 服务端握手：`Server.Accept` / `AcceptWithPools`

```mermaid
sequenceDiagram
    autonumber
    participant H as HTTP handler
    participant S as Server
    participant A as accept()
    participant C as Conn
    participant RL as 读循环 goroutine
    participant T as Timer 分片
    participant E as Event

    H->>S: AcceptWithPools(w, r, pools)
    S->>A: accept(w, r, opts 覆盖池)
    A->>A: verifyClientRequest / authenticateOrigin
    A->>A: 写 101 响应头，Hijack 得到 netConn
    A->>A: initAcceptReaderWriter：从池借 brBuf 建 br（先接上 net/http 已缓冲的字节），bw 不借缓冲
    A->>C: newConn(connConfig)
    C->>C: 包 safeRWC，建 readMu/writeFrameMu/msgReader/msgWriter
    C->>C: 有 Event 且是服务端：eventReadOwned = true
    C->>H: opts.Init(c)（如果设置了；同步执行，此时还不会分发任何消息）
    C-)RL: go startReadLoop()
    C->>T: initHeartbeat：Timer.Add(interval, onHeartbeat)
    C->>E: handleConnect（同步执行 OnConnect 回调）
    C-->>A: *Conn
    A-->>H: *Conn（立即返回）
    Note over H,C: handler 返回后连接仍然存活，由读循环持有；<br/>不要在 handler 里 defer Close
```

注意：读循环在 `newConn` 里就启动了，早于 `Accept` 返回。调用方在 `Accept` 返回后才做的初始化（例如往 `Metadata` 写键），对最先到达的消息和立即断开的回调不一定可见。需要这类初始化时，用 `AcceptOptions.Init` 或 `DynamicPools.Init`，它在读循环启动前同步执行（回归测试 `TestAcceptInitRunsBeforeReadLoop`）。Pulse 用它在读循环启动前登记会话。

### 客户端握手：`Client.Dial`

```mermaid
sequenceDiagram
    autonumber
    participant U as 调用方
    participant Cl as Client
    participant D as dial()
    participant C as Conn

    U->>Cl: Dial(ctx, url)
    Cl->>D: dial(ctx, url, DialOptions)
    D->>D: 生成 Sec-WebSocket-Key，发 HTTP Upgrade
    D->>D: verifyServerResponse（子协议、扩展）
    D->>D: initDialReaderWriter(rwc)
    D->>C: newConn(client=true)
    Note over C: 客户端不设 eventReadOwned，<br/>startReadLoop 立即返回
    C->>C: initHeartbeat，handleConnect
    C-->>U: *Conn
    U->>C: Read(ctx) / Write(ctx, ...)
```

客户端的消息回调（`OnTextMessage` 等）在原生平台上不会被调用，消息要用 `Read` 取；`OnConnect` / `OnDisconnect` 会触发。

### 服务端事件读循环

```mermaid
sequenceDiagram
    autonumber
    participant RL as startReadLoop
    participant R as reader / readLoop
    participant BR as br (bufio)
    participant E as Event
    participant W as writeControl

    loop 每条消息
        RL->>R: readOwned(Background, owner=true)
        R->>R: readMu.lock
        loop 直到数据帧
            R->>BR: readFrameHeader
            alt ping
                R->>BR: 读控制帧体到 readControlBuf（5s 超时）
                R->>E: handlePing(payload 拷贝)
                R->>W: writeControl(opPong)
            else pong
                R->>R: updateLastPongTime，唤醒 activePings
                R->>E: handlePong
            else close
                R->>E: handleClose(code, reason)
                R->>W: 尚未发过 close 则回 close 帧
                R->>R: close()，返回 CloseError
            else text / binary
                R->>R: updateLastPongTime（数据也算存活）
            end
        end
        R->>R: msgReader.reset(h)，readMu.unlock
        R-->>RL: (type, msgReader)
        RL->>RL: consumeEventPayload：按 4 KiB 读入 eventReadBuf（受 SetReadLimit 限制）
        RL->>E: handleMessage(type, payload)
        E->>E: 每个回调先套中间件再调用
        alt 读出错或回调返回错误
            RL->>E: handleError（仅回调错误时）
            RL->>RL: close()，循环退出
        end
    end
```

- 读循环用 `context.Background()`，`prepareRead` 直接返回，不做超时登记；只有控制帧体的读取带 5 s 超时。
- 回调拿到的 `payload` 指向 `eventReadBuf`，下一条消息会覆盖，回调里要保留必须先拷贝。
- 回复 pong 是在读循环里同步写的：写端被占住时，读循环会等在 `plainMu` 上，最多等控制帧的 5 s 超时，超时后连接关闭。
- `OnPing` / `OnPong` 回调返回错误时，当作读错误处理：不回 pong，直接关闭连接，不触发 `OnError`。
- 读出错（包括消息超过 `SetReadLimit`）时直接关闭连接，不触发 `OnError`。`OnError` 只在消息回调返回错误时触发。

### 写路径

```mermaid
flowchart TD
    A[Write / WriteParts / WriteFrame / WriteFrames] --> B{服务端 且 未压缩 且 ctx 没有 Done}
    B -- 是：快速路径 --> C[plainMu.lock Background]
    C --> D[preparePlainWrite：bw 里有残留先 Flush]
    D --> E{总长 ≤ 514 B}
    E -- 是 --> F[栈上数组组帧]
    E -- 否 --> G[defaultFrameBufs 借分级缓冲]
    F --> H[rwc.Write 一次系统调用]
    G --> H
    H --> I[归还缓冲，plainMu.unlock]
    B -- 否：通用路径 --> J[msgWriter.reset：msgWriter.mu.lock ctx]
    J --> K{压缩}
    K -- 否 --> L[writeFrame fin=true]
    K -- 是 --> M[flateWriter 写入，Close 时 writeFrame fin]
    L --> N[plainMu.lock ctx → writeFrameMu.lock ctx]
    M --> N
    N --> O[armTimeout ctx：AfterFunc 到期即 close]
    O --> O2[beginWriteBuf：服务端懒借 bwBuf]
    O2 --> P[帧头写入 bw；客户端生成掩码并逐段掩码]
    P --> Q[帧体写入 bw，fin 时 Flush]
    Q --> R[若是 close 帧：记录 closeSentErr，已收到对端 close 则 close]
    R --> S[endWriteBuf：已 Flush 或连接已关则归还 bwBuf]
```

- `WriteFrame` / `WriteFrames` 接收上层已经编码好的服务端帧（Pulse 的共享帧就走这里）；`WriteFrames` 把多帧拷进同一块缓冲，一次 `Write`。
- 控制帧（ping / pong / close）一律走通用路径 `writeControl`，自带 5 s 超时。
- `SetWriteDeadline` 直接设到底层套接字；Pulse 的慢写处理靠它解开阻塞的 `Write`。

### 心跳

```mermaid
sequenceDiagram
    autonumber
    participant T as Timer 分片 goroutine
    participant C as Conn.onHeartbeat
    participant G as 临时 goroutine
    participant P as 对端
    participant RL as 读循环

    T->>C: 到期回调（执行前已放开 Timer.mu）
    C->>C: heartbeatStep(now)，持 heartbeatMu
    alt 没有待回应的 ping，且距上次 ping ≥ interval
        C->>C: pingAt = now，pending = true
        C-)G: go sendHeartbeatPing()
        C->>T: Timer.Set(min(interval, timeout))
        G->>P: writeControl(opPing, 计数器)
    else 有待回应的 ping，lastPong ≥ pingAt
        C->>C: pending = false，按 interval 安排下次
    else 有待回应的 ping，已等满 timeout
        C->>C: handleHeartbeatFailure → CloseNow
    else 还没到时间
        C->>T: Timer.Set(剩余时间)
    end
    P->>RL: pong 或任意数据帧
    RL->>RL: updateLastPongTime
```

```mermaid
stateDiagram-v2
    [*] --> 等待间隔: initHeartbeat / SetHeartbeat
    等待间隔 --> 等待回应: 到 interval，异步发 ping
    等待回应 --> 等待间隔: 收到 pong 或数据（lastPong ≥ pingAt）
    等待回应 --> 失败: 等满 timeout
    等待回应 --> 失败: ping 写出失败
    失败 --> [*]: CloseNow
    等待间隔 --> [*]: DisableHeartbeat / close
```

定时器回调里不做任何网络等待，所以同一分片上一个卡住的对端不会推迟其他连接的心跳。

### 关闭

主动关闭 `Close(code, reason)`：

```mermaid
sequenceDiagram
    autonumber
    participant U as 调用方
    participant C as Conn
    participant RL as 读循环
    participant P as 对端
    participant E as Event

    U->>C: Close(code, reason)
    C->>C: writeClose → writeControl(opClose)，记 closeSentErr
    C->>P: close 帧
    C->>C: waitCloseHandshake：readMu.lock（5s）
    Note over C,RL: 服务端读循环正持有 readMu 阻塞在读上
    P->>RL: 回 close 帧
    RL->>E: handleClose
    RL->>RL: 已发过 close：放开 readMu，调用 close()
    C->>C: close()（closeOnce）
    C->>C: closedFlag=true，close(closed)，stopHeartbeat
    C->>E: handleDisconnect
    C->>C: 摘下读侧 AfterFunc，归还 brBuf / bwBuf（正在写帧则留给写者归还），rwc.Close，msgWriter/msgReader 收尾
    C->>C: waitGoroutines（最多 15s）
    C-->>U: err
```

`CloseNow` 跳过握手，直接 `close()` 再 `waitGoroutines`。对端先发 close 时，读循环在 `handleControl` 里回 close 帧后调用 `close()`。读写出错、心跳超时、`armTimeout` 到期，最终也都走 `close()`。`OnClose` 只在收到 close 帧时触发；`OnDisconnect` 每条连接在 `close()` 里触发一次。

# 数据结构

[English](../../understanding/data-structures.md) | 中文

本页讲 BlazeWave 的核心结构之间的关系、每条连接持有什么资源、有哪些锁。各结构在什么时序下被使用，见 [架构与时序](architecture.md)。

## 总览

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
    Server *-- Event : 内嵌，同一实例写进 AcceptOptions.Event
    Client *-- Event
    AcceptOptions --> Event
    DynamicPools ..> AcceptOptions : AcceptWithPools 按连接覆盖池
    Server ..> Conn : accept 创建
    Client ..> Conn : dial 创建
    Conn --> Event : 共享，所有连接同一个
    Conn *-- msgReader
    Conn *-- msgWriter
    Conn *-- Metadata
    Conn --> Pool : brBuf / bwBuf 借自池，close 时归还
    Conn --> Timer : 心跳条目挂在共享堆上
    Timer *-- TimerData
    RingPool *-- Pool : 每分片一个，首次使用才分配
    RingPool *-- Timer : 每分片一个，首次使用才启动 goroutine
```

要点：

- **`Event` 是全局共享的**。一个 `Server` 只有一个 `Event`，它接受的所有连接都指向它。注册（`OnXxx` / `Use`）是写时复制：在 `Event.mu` 下重建一份不可变快照，中间件此时就套好；分发只原子读快照，不加锁。没有中间件时直接调用强类型回调，不分配；有中间件时每次分发分配一个 `EventArgs`。连接建立后再注册也是安全的，对之后的事件生效。
- **读缓冲按连接持有，服务端写缓冲按需借用**。配了 `ReaderPool` 时，`br` 背后的 `pool.Buffer` 从池里借出，连接活着就一直占着，`close()` 时归还。服务端配了 `WriterPool` 时 `bw` 不常驻，只在通用写路径上临时借用。没配池时 `br`、`bw` 各自分配 4 KiB 并常驻。`RingPool` 的默认值是 32 个分片，每分片 32 个 8 KiB 缓冲，首次使用某个分片时才分配，不够时 `Pool.grow` 再分配一批。
- **定时器是共享的最小堆**。每个连接在某个 `Timer` 分片的堆上有一个 `TimerData`；一个分片只有一个 goroutine。没有传共享定时器时，`armHeartbeatLocked` 会给这条连接单独 `NewTimer(1)`，这时每连接多一个 goroutine。
- **`Metadata` 是给上层用的旁路存储**。BlazeWave 自己不读它；Pulse 用它存 `sessionKey`，把 `Conn` 映射回 `Session`。

## 每连接持有的资源

| 资源        | 服务端（有 `Event`）                                                                                                                      | 客户端                       |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| goroutine   | 1 个事件读循环（`startReadLoop`，阻塞在读帧头上）                                                                                         | 0（由调用方的 `Read` 驱动）  |
| 读缓冲 `br` | 常驻。有读池时用池缓冲（`RingPool` 默认 8 KiB），否则 4 KiB                                                                               | 同左                         |
| 写缓冲 `bw` | 有写池时懒借：只在 `writeFrame`（控制帧、带 ctx 的写、压缩、分片）期间借用，写完且已 Flush 就归还，直写快路径不用它；没有写池时常驻 4 KiB | 常驻（掩码要用 `bw` 的缓冲） |
| 事件读缓冲  | `eventReadBuf`，按收到过的最大消息增长，不缩回                                                                                            | 无                           |
| 控制帧缓冲  | `readControlBuf [125]byte`，内嵌在 `Conn` 里                                                                                              | 同左                         |
| 心跳        | 共享堆上一个 `TimerData`；发 ping 时临时起一个 goroutine，写完即退出                                                                      | 同左                         |
| 读写超时    | `context.AfterFunc`，不占 goroutine。读侧对同一个 ctx 只登记一次，连续读复用，ctx 变化或连接关闭时摘下；ctx 在两次读之间取消不会关连接    | 同左                         |
| `Metadata`  | 一个 map + 读写锁                                                                                                                         | 同左                         |

合计：一条服务端连接常驻一个读缓冲、一个读 goroutine 的栈（实测约 4 KiB）、按最大入站消息大小的 `eventReadBuf`，以及 `Conn` 本身。Pulse 用 4 KiB 读池、懒借写缓冲时，20 万连接实测每连接 Go 堆约 10.9 KiB（含 Pulse 会话和握手请求）加栈 4.0 KiB，见 [性能特性](performance.md#每连接内存)。

## 锁

| 锁                      | 类型        | 保护什么                                                               | 能否被 ctx 打断                                             |
| ----------------------- | ----------- | ---------------------------------------------------------------------- | ----------------------------------------------------------- |
| `readMu`                | 通道锁 `mu` | 同一时刻只有一个读者在读帧                                             | 能（`lock(ctx)`；连接关闭也会返回）                         |
| `msgWriter.mu`          | 通道锁      | 一条消息从 `reset` 到 `Close` 独占写者                                 | 能                                                          |
| `msgWriter.writeMu`     | 通道锁      | 单次 `Write` / `Close` 调用                                            | 能                                                          |
| `plainMu`               | 通道锁 `mu` | 所有写出共用：快速路径、`WriteFrame(s)`，以及 `writeFrame` 的入口      | 能（`writeFrame` 用调用方 ctx；快速路径只在连接关闭时返回） |
| `writeFrameMu`          | 通道锁      | `writeFrame` 内写帧头和帧体到 `bw`                                     | 能                                                          |
| `bwMu`                  | `Mutex`     | `bwBuf` 的借还和 `bwBusy`；写帧期间 `close()` 不归还，由写者结束时归还 | —                                                           |
| `readArmMu`             | `Mutex`     | 读侧已登记的 `AfterFunc` 及其 ctx                                      | —                                                           |
| `closeStateMu`          | `RWMutex`   | `closeSentErr` / `closeReceivedErr`                                    | —                                                           |
| `closeMu` + `closeOnce` |             | `close()` 只执行一次                                                   | —                                                           |
| `heartbeatMu`           | `Mutex`     | 心跳配置、`heartbeatPingAt` / `heartbeatPending`、`heartbeatTimerData` | —                                                           |
| `activePingsMu`         | `Mutex`     | `Ping` 等待中的 pong 表                                                | —                                                           |
| `Event.mu`              | `Mutex`     | 只串行化注册；分发读原子快照 `Event.snap`，不加锁                      | —                                                           |
| `Timer.mu`              | `Mutex`     | 最小堆和空闲链表；执行回调前会先放开                                   | —                                                           |

加锁顺序：`msgWriter.mu` → `msgWriter.writeMu` → `plainMu` → `writeFrameMu`。快速路径只拿 `plainMu`。

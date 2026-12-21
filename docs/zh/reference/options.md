# 选项

[English](../../reference/options.md) | 中文

## 服务端：`NewServer(opts ...ServerOptions)`

| 选项                                         | 默认                                                                 | 说明                                                           |
| -------------------------------------------- | -------------------------------------------------------------------- | -------------------------------------------------------------- |
| `WithServerSubprotocols([]string)`           | 无                                                                   | 支持的子协议，按顺序和客户端协商                               |
| `WithServerOriginPatterns([]string)`         | 只允许同源                                                           | 允许跨域的 Origin 主机模式，用 `path.Match` 匹配，不区分大小写 |
| `WithServerInsecureSkipVerify(bool)`         | `false`                                                              | 跳过 Origin 校验。优先用 `OriginPatterns`                      |
| `WithServerCompressionMode(CompressionMode)` | `CompressionDisabled`                                                | permessage-deflate；开了压缩就不走直写快路径                   |
| `WithServerCompressionThreshold(int)`        | `CompressionContextTakeover` 128，`CompressionNoContextTakeover` 512 | 小于这个字节数的消息不压缩                                     |
| `WithServerReaderPool(*pool.Pool)`           | 无，每连接自己分配 4 KiB                                             | 读缓冲池                                                       |
| `WithServerWriterPool(*pool.Pool)`           | 无，每连接常驻 4 KiB                                                 | 写缓冲池；有池时服务端只在通用写路径上临时借用                 |
| `WithServerHeartbeatInterval(time.Duration)` | 0（关闭）                                                            | 心跳间隔                                                       |
| `WithServerHeartbeatTimeout(time.Duration)`  | 0                                                                    | 心跳超时                                                       |
| `WithServerHeartbeatTimer(*timer.Timer)`     | 无，每连接一个定时器                                                 | 共享心跳定时器                                                 |

`Server` 内嵌 `*Event`，回调直接注册在 `server` 上。

## `AcceptOptions` 和 `DynamicPools`

`Server.Accept` 用构造时的选项。`Server.AcceptWithPools(w, r, *DynamicPools)` 可以为这一条连接覆盖：

| 字段                             | 说明                                              |
| -------------------------------- | ------------------------------------------------- |
| `ReaderPool pool.BufferPool`     | 读缓冲池                                          |
| `WriterPool pool.BufferPool`     | 写缓冲池                                          |
| `HeartbeatTimer timer.TimerPool` | 心跳定时器                                        |
| `Init func(*Conn)`               | 在读循环启动前同步执行。覆盖 `AcceptOptions.Init` |

也可以不用 `Server`，直接调用包级的 `blazewave.Accept(w, r, *AcceptOptions)`。`AcceptOptions` 包含上表服务端选项对应的字段，以及 `Event *Event` 和 `Init func(*Conn)`。

## 客户端：`NewClient(opts ...ClientOptions)`

| 选项                                                           | 说明                                                   |
| -------------------------------------------------------------- | ------------------------------------------------------ |
| `WithClientHTTPClient(*http.Client)`                           | 握手用的 HTTP 客户端，可以自定义拨号（例如绑定源地址） |
| `WithClientHTTPHeader(http.Header)`                            | 握手请求附带的头                                       |
| `WithClientHost(string)`                                       | 覆盖 `Host` 头                                         |
| `WithClientSubprotocols([]string)`                             | 请求的子协议                                           |
| `WithClientCompressionMode` / `WithClientCompressionThreshold` | 同服务端                                               |
| `WithClientReaderPool` / `WithClientWriterPool`                | 客户端读写缓冲都常驻                                   |
| `WithClientHeartbeatInterval` / `Timeout` / `Timer`            | 同服务端                                               |

## `core/pool`

| API                                             | 说明                                     |
| ----------------------------------------------- | ---------------------------------------- |
| `NewPool(bufNum, bufSize int) *Pool`            | 固定大小缓冲的空闲链表，不够时再分配一批 |
| `NewRingPool(opts ...Option) *RingPool`         | 分片的读池、写池、定时器，首次使用时分配 |
| `WithBufferSize(reader, writer int)`            | 读写缓冲大小，`<= 0` 保持默认 8192       |
| `RingPool.Reader(i)` / `Writer(i)` / `Timer(i)` | 取第 `i` 个分片（按分片数取模）          |
| `RingPool.Close()`                              | 停止所有定时器分片                       |

`RingPool` 默认 32 个分片，每个读写分片 32 个 8192 字节缓冲，每个定时器分片容量 2048。

## `core/timer`

`NewTimer(capacity int) *Timer`：最小堆 + 一个 goroutine，实现 `TimerPool`（`Add`、`Set`、`Del`、`Stop`）。

## 固定值

| 值         | 说明                                                      |
| ---------- | --------------------------------------------------------- |
| 32768 字节 | 默认单条消息读上限，用 `Conn.SetReadLimit` 改             |
| 5 s        | 控制帧（ping、pong、close）的写超时，以及读控制帧体的超时 |
| 5 s        | `Close` 等待对端 close 帧的时间                           |
| 15 s       | 关闭时等待内部 goroutine 退出的上限                       |

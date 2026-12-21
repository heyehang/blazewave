# 连接与事件

[English](../../reference/conn-and-events.md) | 中文

## 事件回调

`Server` 和 `Client` 都内嵌 `*Event`，回调注册在它们上面。一个 `Server` 只有一个 `Event`，它接受的所有连接共用。

| 方法                  | 回调签名                                                 | 何时触发                                           |
| --------------------- | -------------------------------------------------------- | -------------------------------------------------- |
| `OnConnect`           | `func(ctx, *Conn) error`                                 | 握手完成、读循环启动后，在 `Accept` 返回前同步执行 |
| `OnTextMessage`       | `func(ctx, *Conn, payload []byte) error`                 | 收到完整的文本消息（分片已合并、已解压）           |
| `OnBinaryMessage`     | 同上                                                     | 收到完整的二进制消息                               |
| `OnPing`              | `func(ctx, *Conn, payload []byte) error`                 | 收到 ping；回调返回后自动回 pong                   |
| `OnPong`              | `func(ctx, *Conn, payload []byte) error`                 | 收到 pong                                          |
| `OnClose`             | `func(ctx, *Conn, code StatusCode, reason string) error` | 收到对端的 close 帧                                |
| `OnDisconnect`        | `func(ctx, *Conn) error`                                 | 连接关闭时，每条连接一次，不论原因                 |
| `OnError`             | `func(ctx, *Conn, err error) error`                      | 消息回调返回错误时                                 |
| `Use(MiddlewareFunc)` | `func(next HandlerFunc) HandlerFunc`                     | 包住以上所有回调                                   |

规则：

- **消息回调只在服务端连接上触发**（以及 WASM 客户端）。原生平台的客户端连接要用 `Read`；客户端的 `OnConnect`、`OnDisconnect` 会触发。
- **`payload` 只在回调期间有效**，下一条消息会覆盖它。要保留就先拷贝。
- **消息、ping、pong、close 回调在这条连接的读 goroutine 里串行执行**。回调阻塞会阻塞这条连接的读，但不影响其他连接。
- **`OnConnect` 和 `OnDisconnect` 不在读 goroutine 里**：`OnConnect` 执行时读循环已经启动，第一条消息的回调可能和它并发；`OnDisconnect` 由触发关闭的那个 goroutine 执行（读循环、心跳、写出错的调用方）。要在第一条消息之前准备好连接状态，用 `DynamicPools.Init`，见 [配置缓冲池](../how-to/buffer-pools.md#在读循环启动前初始化连接)。
- **回调返回错误的后果**：

  | 回调                                              | 返回错误时                              |
  | ------------------------------------------------- | --------------------------------------- |
  | 消息回调                                          | 触发 `OnError`，然后关闭连接            |
  | `OnPing` / `OnPong`                               | 关闭连接（不回 pong，不触发 `OnError`） |
  | `OnConnect`、`OnClose`、`OnDisconnect`、`OnError` | 忽略                                    |

- 读出错（对端断开、协议错误、消息超过读上限）时直接关闭连接，触发 `OnDisconnect`，不触发 `OnError`。
- 同一类事件注册多个回调时按注册顺序执行，有一个返回错误就停止。
- 注册是写时复制，可以在连接已建立后注册，对之后的事件生效。没有中间件时，派发零分配；有中间件时每次派发分配一个 `EventArgs`。

## `Conn`

### 写

| 方法                                       | 说明                                           |
| ------------------------------------------ | ---------------------------------------------- |
| `Write(ctx, typ, p)`                       | 写一条消息                                     |
| `WriteParts(ctx, typ, parts...)`           | 一条消息由多段组成，不需要先拼接               |
| `Writer(ctx, typ) (io.WriteCloser, error)` | 流式写一条消息，`Close` 时结束                 |
| `WriteFrame(ctx, frame)`                   | 写一个已编码的服务端帧，只限服务端             |
| `WriteFrames(ctx, frames)`                 | 写多个已编码的服务端帧，快速路径上一次系统调用 |
| `WriteFrameBatch(ctx, typ, frames)`        | 写多条未编码的消息，快速路径上一次系统调用     |
| `AppendServerFrame(dst, typ, payload)`     | 包级函数，编码一个不带掩码的服务端帧           |
| `SetWriteDeadline(t)`                      | 直接设到底层套接字；零值清除                   |

服务端连接、未压缩、`ctx` 没有 `Done` 时走直写快路径，见 [写出预编码的帧](../how-to/write-prebuilt-frames.md#快速路径的条件)。写可以从多个 goroutine 并发调用。

### 读（客户端，或没有事件分发的连接）

| 方法                                          | 说明                                                                               |
| --------------------------------------------- | ---------------------------------------------------------------------------------- |
| `Read(ctx) (MessageType, []byte, error)`      | 读一条完整消息                                                                     |
| `Reader(ctx) (MessageType, io.Reader, error)` | 流式读一条消息                                                                     |
| `CloseRead(ctx) context.Context`              | 起一个 goroutine 读并丢弃所有数据消息，用于只写的连接；返回的 ctx 在连接关闭时取消 |
| `SetReadLimit(n)`                             | 单条消息上限，默认 32768 字节                                                      |
| `ReadOwnedByEventLoop() bool`                 | 是否由服务端读循环独占读                                                           |

服务端事件连接上调用 `Read` / `Reader` 返回 `ErrEventLoopOwnsRead`。

### 控制与关闭

| 方法                                                                           | 说明                                                                           |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ |
| `Ping(ctx) error`                                                              | 发 ping 并等 pong。客户端连接上必须有一个 goroutine 在 `Read`，否则收不到 pong |
| `Close(code, reason) error`                                                    | 发 close 帧，最多等 5 s 对端回 close 帧，然后关闭                              |
| `CloseNow() error`                                                             | 不握手，直接关闭                                                               |
| `SetHeartbeat` / `EnableHeartbeat` / `DisableHeartbeat` / `GetHeartbeatStatus` | 见 [配置心跳](../how-to/heartbeat.md)                                          |

### 其他

| 成员                           | 说明                                                                                                |
| ------------------------------ | --------------------------------------------------------------------------------------------------- |
| `Metadata *Metadata`           | 每连接一个加锁的 `map[string]string`，供上层存数据；`Set`、`Get`、`Delete`、`Has`、`Count`、`Clear` |
| `Subprotocol()`                | 协商出的子协议                                                                                      |
| `RemoteAddr()` / `LocalAddr()` | 地址                                                                                                |

## 关闭时触发哪些回调

| 关闭原因                      | `OnClose`               | `OnDisconnect`               |
| ----------------------------- | ----------------------- | ---------------------------- |
| 对端发 close 帧               | 触发                    | 触发                         |
| 对端断开、读错误、协议错误    | —                       | 触发                         |
| 心跳超时                      | —                       | 触发                         |
| 消息回调返回错误              | —                       | 触发（之前先触发 `OnError`） |
| 本端调用 `Close` / `CloseNow` | 对端回了 close 帧时触发 | 触发                         |

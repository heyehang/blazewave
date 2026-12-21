# 版本变化

[English](CHANGES.md) | 中文

## 未发布

基于 `a4f480d`。

### 新增

- `Conn.WriteFrame` / `WriteFrames`：写已编码的服务端帧，快速路径上一次系统调用。
- `Conn.WriteParts`：一条消息由多段组成，不需要先拼接。
- `Conn.WriteFrameBatch`：多条消息一次系统调用。
- `AppendServerFrame`：编码一个不带掩码的服务端帧。
- `Conn.SetWriteDeadline`：直接设到底层套接字。
- `AcceptOptions.Init` / `DynamicPools.Init`：在读循环启动前同步执行。
- `pool.WithBufferSize`：设置 `RingPool` 的读写缓冲大小。
- `RingPool.Close`：停止已启动的定时器分片。
- `Conn.ReadOwnedByEventLoop` 和 `ErrEventLoopOwnsRead`：服务端事件连接上调用 `Read` 时明确返回错误。

### 变化

- **模块路径改为 `github.com/heyehang/blazewave/v2`**：Go 要求 v2 及以上的模块路径带主版本号。import 改成 `github.com/heyehang/blazewave/v2`，包名仍是 `blazewave`。`v2.0.0` 这个 tag 发布时还是旧路径，无法使用，第一个可用版本是 `v2.0.1`。
- **回调注册改为写时复制**：派发只原子读快照，无中间件时零分配（24.8 ns、1 次分配 → 4.4 ns、0 次）。`event.go` 两端共用，删除 `event_js.go`。
- **去掉每连接的 `timeoutLoop` goroutine**：读写超时改用 `context.AfterFunc`，读侧对同一个 ctx 只登记一次。
- **心跳改为状态机**：定时器回调只做判断，ping 在临时 goroutine 里写出；不再给每个连接增加常驻 goroutine。
- **服务端写缓冲按需借用**：有写池时只在通用写路径上借用。4096 连接的堆从 132 MB 降到 89 MB。
- **`RingPool` 分片首次使用时才分配**，不再启动时占满全部分片。
- `plainMu` 改为可被 ctx 打断的通道锁。

### 修复

- 读循环在 `Accept` 返回前启动，上层在返回后才做的登记对最先到达的消息不可见（新增 `Init` 解决）。
- 一次卡在慢对端的写会让 ping、pong、close 无限期等待。
- 控制帧强制 5 s 超时导致每连接常驻 `timeoutLoop`；心跳在定时器回调里同步等 pong，一个慢对端拖住同分片所有心跳；`interval > timeout` 时误杀健康连接。
- 握手时可能丢掉 `net/http` 已缓冲的字节。
- `close()` 可能把正在写的缓冲还回池。
- 建读写器时白分配一次 8 KiB。
- 多连接共享一个可取消 ctx 时，每读一帧都抢 ctx 的锁。
- `nextPowerOfTwo` 把 2 的幂翻倍。
- `export_test_internal.go` 不是 `_test.go` 文件，把 `NewConn`、`NewConnConfig`、`NewCompressionOptions` 等测试辅助函数导出到了公开 API；改名为 `export_internal_test.go`。
- `BenchmarkAccept` 每次迭代用 `Close` 等满关闭握手超时（5 s），结果没有意义；改为 `CloseNow`，并删除与它重复的 `BenchmarkAcceptOverhead`。
- `examples/shared-mascot` 判断 `ErrConnectionClosed`、`ErrBrokenPipe`、`ErrWriteBrokenPipe` 这些从不返回的错误；改为 `IsNetworkClosed(err) || errors.Is(err, syscall.EPIPE)`。
- 补上上游 nhooyr/websocket 的 ISC 许可声明，见 [NOTICE](NOTICE)。

### 已知问题

- 原生平台上客户端的消息回调（`OnTextMessage`、`OnBinaryMessage`、`OnPing`、`OnPong`）不会被调用，客户端要用 `Read`。
- `errors.go` 里大部分错误值从不返回，见 [错误](docs/zh/reference/errors.md#已声明但当前不会返回的错误)。
- `Conn.WriteControl` 是导出方法，但参数类型 `opcode` 未导出，包外无法调用。

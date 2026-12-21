# BlazeWave

[![Go Reference](https://pkg.go.dev/badge/github.com/heyehang/blazewave/v2.svg)](https://pkg.go.dev/github.com/heyehang/blazewave/v2)
[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go&logoColor=white)](https://golang.org)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE.txt)

[English](README.md) | 中文

BlazeWave 是 Go 的事件驱动 WebSocket 库，面向要承载大量连接的服务端。

## 安装

```sh
go get github.com/heyehang/blazewave/v2
```

> [!NOTE]
> BlazeWave 改造自 [nhooyr/websocket](https://github.com/nhooyr/websocket)（现为 [coder/websocket](https://github.com/coder/websocket)），上游以 ISC 许可发布，见 [NOTICE](NOTICE)。
> 需要会话、二进制协议和广播时，用基于它的 [BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse)。

## 特点

- 事件驱动服务端：`Accept` 立即返回，读 goroutine 读出完整消息后调用[回调](docs/zh/reference/conn-and-events.md)
- 回调注册写时复制，支持中间件；无中间件时派发零分配（约 4.4 ns）
- `Init` 钩子在读循环启动前执行，第一条消息到达时连接上的状态已经就绪
- 服务端写快速路径：未压缩的一条消息一次 `write` 系统调用
- [预编码帧](docs/zh/how-to/write-prebuilt-frames.md)：用 `AppendServerFrame` 编码一次，再用 `WriteFrame`、`WriteFrames` 或 `WriteFrameBatch` 发送
- [缓冲池](docs/zh/how-to/buffer-pools.md)：分片读写池，写缓冲只在需要时借用
- [心跳](docs/zh/how-to/heartbeat.md)挂在共享定时器上，不给每条连接加 goroutine
- 读写完整支持 [context.Context](https://blog.golang.org/context)
- 关闭握手、`CloseNow`，以及给只写连接用的 `CloseRead`
- [net.Conn](https://pkg.go.dev/github.com/heyehang/blazewave/v2#NetConn) 包装和每连接的 `Metadata`
- [RFC 7692](https://tools.ietf.org/html/rfc7692) permessage-deflate 压缩
- 掩码有 amd64 和 arm64 汇编实现
- 运行时没有第三方依赖
- 客户端可编译到 Wasm

## 路线图

- [ ] 原生平台上调用客户端的消息回调（目前客户端用 `Read` 收消息）
- [ ] 清理 `errors.go` 里从不返回的错误值
- [ ] 让包外可以调用 `Conn.WriteControl`（参数类型 `opcode` 未导出）
- [ ] 在 Linux 物理机上用 TCP 做容量压测，并和其他库同机对比
- [ ] 打 tag 发布

## 示例

完整的前后端示例见 [聊天示例](examples/chat/)。示例在 `examples` 目录里运行，浏览器打开 <http://localhost:8888>；两个示例都监听 8888，一次运行一个。

| [聊天](examples/chat/) | [共享吉祥物](examples/shared-mascot/) |
| --- | --- |
| ![聊天示例](examples/chat/static/chat_example.gif) | ![共享吉祥物示例](examples/shared-mascot/static/mascot.gif) |
| `cd examples && go run ./chat` | `cd examples && go run ./shared-mascot` |
| 群聊，侧栏显示在线用户，加入、离开有系统通知 | 多人拖动同一个 Go 吉祥物，所有人实时看到同一个位置 |

### 服务端

```go
server := blazewave.NewServer()

server.OnTextMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
	// payload 会被下一条消息覆盖，要保留就先拷贝。
	return conn.Write(ctx, blazewave.MessageText, payload)
})

http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
	// Accept 立即返回，连接由读循环持有，handler 返回时不要 Close。
	if _, err := server.Accept(w, r); err != nil {
		log.Printf("accept: %v", err)
	}
})
log.Fatal(http.ListenAndServe(":8080", nil))
```

### 客户端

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

完整步骤见 [快速上手](docs/zh/start/quickstart.md)。

## 对比

### coder/websocket

BlazeWave 从 [nhooyr/websocket](https://github.com/nhooyr/websocket) 改造而来，上游现由 Coder 维护，即 [coder/websocket](https://github.com/coder/websocket)。帧编解码、掩码、握手校验、permessage-deflate 和 Wasm 客户端基本沿用上游。

coder/websocket 的优势：

- 成熟、使用广泛，由 Coder 维护
- API 极简：在自己的 goroutine 里调用 `Read`
- 公开的 [wsjson](https://pkg.go.dev/github.com/coder/websocket/wsjson) 辅助包（BlazeWave 只在内部保留）

BlazeWave 的优势：

- 事件驱动服务端，支持回调和中间件
- 缓冲池和共享心跳定时器，减少每连接的内存和 goroutine
- 预编码帧和一次系统调用的服务端写路径，适合把同一条消息发给很多连接
- 掩码有汇编实现

改了什么、为什么改，见 [设计取舍](docs/zh/understanding/design-decisions.md)。

### gobwas/ws 和 lesismal/nbio

[gobwas/ws](https://github.com/gobwas/ws) 和 [lesismal/nbio](https://github.com/lesismal/nbio) 用更底层或基于 epoll 的 API 追求极高的连接数。BlazeWave 仍是基于 `net/http`、每连接一个读 goroutine，也还没有和它们同机对比过。

## 性能

BlazeWave 还没有单独的容量数据。作为 Pulse 的传输层时，服务端 4 核拐点约 40–61 万次投递/s，20 万连接每连接 Go 堆加栈约 15 KiB（Apple M1 Max，Unix socket）。详见 [性能特性](docs/zh/understanding/performance.md) 和 [压测](bench/zh/README.md)。

## 文档

| | |
| --- | --- |
| [快速上手](docs/zh/start/quickstart.md) | 服务端和客户端 |
| [操作指南](docs/zh/README.md) | 缓冲池和共享定时器、心跳、写出预编码的帧、运行压测 |
| [参考](docs/zh/reference/options.md) | 选项、连接与事件、错误 |
| [原理](docs/zh/understanding/architecture.md) | 架构与时序、数据结构、性能特性、设计取舍 |
| [版本变化](CHANGES_zh.md) | 改动、修复、已知问题 |

## 许可证

[Apache 2.0](LICENSE.txt)。上游代码以 ISC 许可发布，见 [NOTICE](NOTICE)。

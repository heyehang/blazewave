# 写出预编码的帧

[English](../../how-to/write-prebuilt-frames.md) | 中文

本页说明怎样把同一条消息高效地发给很多服务端连接：只编码一次，每条连接一次系统调用。

## 什么时候用

普通的 `conn.Write` 每次都要为这条连接组帧。如果同一条消息要发给 N 条连接，可以先编码一次完整的 WebSocket 帧，再对每条连接调用 `WriteFrame`。[BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse) 的广播就是这样做的。

## 编码一次，写给多条连接

```go
frame := blazewave.AppendServerFrame(nil, blazewave.MessageBinary, payload)

for _, c := range conns {
	if err := c.WriteFrame(context.Background(), frame); err != nil {
		// 连接已断或写出错，按你的逻辑摘除
	}
}
```

`AppendServerFrame` 生成不带掩码的服务端帧。`WriteFrame` 返回前，`frame` 不能被修改或复用。

## 一次写出多帧

同一条连接上积压了多条消息时：

```go
err := c.WriteFrames(ctx, [][]byte{frame1, frame2, frame3})
```

多帧会拷进一块缓冲，用一次系统调用写出。如果你手里是未编码的消息，用 `WriteFrameBatch`：

```go
err := c.WriteFrameBatch(ctx, blazewave.MessageBinary, [][][]byte{
	{header1, body1},
	{header2, body2},
})
```

每条消息可以由多段组成（例如头和体分开），不需要先拼接。只有一条消息时用 `WriteParts(ctx, typ, header, body)`。

## 快速路径的条件

下面三条都满足时，这些方法走直写快路径：一次系统调用，不借写缓冲。

| 条件                                             | 不满足时                                  |
| ------------------------------------------------ | ----------------------------------------- |
| 服务端连接                                       | `WriteFrame` 返回错误；客户端帧必须带掩码 |
| 没有协商压缩                                     | 走通用路径，逐条压缩后写出                |
| `ctx` 没有 `Done`（例如 `context.Background()`） | 走通用路径，带截止时间，会重新组帧        |

快速路径不能用 ctx 设超时。要防止慢客户端把写卡住，用 `conn.SetWriteDeadline` 给套接字设截止时间，写超时会返回错误。Pulse 对超过 1 秒还没写完的连接就是这样处理的。

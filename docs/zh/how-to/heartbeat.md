# 配置心跳

[English](../../how-to/heartbeat.md) | 中文

本页说明怎样让服务端主动发现已经断开、但没有发 close 帧的连接。

## 打开心跳

心跳默认关闭。在服务端选项里设间隔和超时：

```go
server := blazewave.NewServer(
	blazewave.WithServerHeartbeatInterval(30*time.Second),
	blazewave.WithServerHeartbeatTimeout(10*time.Second),
	blazewave.WithServerHeartbeatTimer(timer.NewTimer(1024)),
)
```

规则：

- 每隔 `interval` 发一次 ping。
- 从发出 ping 开始计时，`timeout` 内收到 pong **或任何数据帧**都算存活。
- 超时后立即关闭连接（`CloseNow`），触发 `OnDisconnect`。
- ping 写出失败也按超时处理。

**一定要传共享定时器**。不传时，每条开了心跳的连接会单独创建一个定时器，多一个常驻 goroutine。

## 单条连接调整

```go
conn.SetHeartbeat(15*time.Second, 5*time.Second)
conn.DisableHeartbeat()
conn.EnableHeartbeat() // 30 s 间隔，10 s 超时

enabled, interval, timeout, lastPong, failed := conn.GetHeartbeatStatus()
```

## 选值

| 场景                                | 间隔                                 | 超时   |
| ----------------------------------- | ------------------------------------ | ------ |
| 前面有负载均衡（空闲超时常见 60 s） | 小于负载均衡的空闲超时，例如 30 s    | 10 s   |
| 移动网络，希望尽快发现断线          | 10–15 s                              | 5–10 s |
| 连接数很大，CPU 紧                  | 拉长间隔；每次 ping 是一次写系统调用 | —      |

`interval` 可以大于 `timeout`，两者独立计时。

## 实现要点

定时器回调里只做判断，ping 在临时 goroutine 里写出。所以一个卡住的对端不会推迟同一定时器分片上其他连接的心跳。状态机见 [架构与时序：心跳](../understanding/architecture.md#心跳)。

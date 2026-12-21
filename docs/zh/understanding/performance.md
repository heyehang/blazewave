# 性能特性

[English](../../understanding/performance.md) | 中文

本页讲 BlazeWave 的性能由什么决定。数据来自 Apple M1 Max、macOS 15.8、Go 1.27.4。

**BlazeWave 还没有单独的容量数据**（每核吞吐、握手速率、空闲连接内存都没有单独测过），也没有和其他库同机对比。下面的容量数字来自上层 [Pulse](https://github.com/heyehang/blazewave-pulse/blob/main/docs/zh/understanding/performance.md) 的压测，BlazeWave 是其中的传输层。

## 写：一次系统调用

服务端写出在满足条件时（未压缩、ctx 没有 `Done`）走直写快路径：

- 514 字节以内的帧在栈上组装，更大的从进程级分级缓冲（1 KiB – 2 MiB，12 级）借用；
- 一条消息一次 `write` 系统调用，不经过 `bufio.Writer`；
- `WriteFrames` / `WriteFrameBatch` 把多帧拷进一块缓冲，一次系统调用。

Pulse 压测中服务端 CPU 约 75% 在写系统调用上，Pulse 和 BlazeWave 自身的用户态代码合计不到 2%。也就是说写路径的上限基本由内核决定，进一步的收益要靠减少系统调用次数（合帧）。

## 读：每连接一个 goroutine

服务端每条连接一个读 goroutine，阻塞在读帧头上，由 Go runtime 的 netpoller 等待就绪。完整消息读进每连接的 `eventReadBuf` 再调用回调。

- 读侧超时用 `context.AfterFunc`，不占 goroutine；对同一个 ctx 只登记一次。多条连接共享一个可取消 ctx 时，原来每读一帧都要抢 ctx 的锁，现在不会：64 连接共享 ctx 时每次读从 2.15 µs 降到约 0.8–1 µs。
- 服务端读循环用 `context.Background()`，完全不做超时登记。

## 事件派发

| 场景                 | 每次派发 | 分配       |
| -------------------- | -------- | ---------- |
| 1 个回调，无中间件   | 4.4 ns   | 0          |
| 3 个回调，无中间件   | 8.6 ns   | 0          |
| 3 个回调，2 个中间件 | 29.6 ns  | 80 B，1 次 |

回调列表是写时复制的不可变快照，派发只做一次原子读。中间件在注册时就套好，派发时不再构造闭包。

## 每连接内存

一条服务端连接常驻：

| 项目                              | 大小                               |
| --------------------------------- | ---------------------------------- |
| 读 goroutine 的栈                 | 约 4 KiB                           |
| 读缓冲 `br`                       | 池缓冲大小，或 4 KiB               |
| 写缓冲 `bw`                       | 有写池时 0（按需借用）；否则 4 KiB |
| `eventReadBuf`                    | 收到过的最大消息大小               |
| `Conn` 结构、`Metadata`、心跳条目 | 未单独测量                         |

Pulse 用 4 KiB 读池、懒借写缓冲时，20 万连接实测每连接 Go 堆 10.9 KiB（含 Pulse 会话和保留的握手请求）加栈 4.0 KiB。写缓冲改为懒借之前，4096 连接的堆是 132 MB，之后是 89 MB。

心跳不增加常驻 goroutine：传入共享定时器时，所有连接共用一个分片 goroutine；ping 在临时 goroutine 里写出。1024 连接时开心跳 1078 个 goroutine，关心跳 1040 个。

## 锁的代价

所有写共用一把可被 ctx 打断的通道锁 `plainMu`。无竞争时加解锁约 62 ns（普通互斥锁约 14 ns），相对每条消息约 6 µs 的写 CPU 不到 1%。换来的是：一次卡住的写不会让 ping、pong、close 无限期等待。

## 微基准

| 基准                               | 结果               | 分配         |
| ---------------------------------- | ------------------ | ------------ |
| `EventRead` 64 B（单连接回环往返） | 54.9 µs            | 4290 B，9 次 |
| `EventRead` 4 KiB                  | 72.1 µs，56.8 MB/s | 4291 B，9 次 |
| `ReadSharedCtx`（64 连接共享 ctx） | 765 ns             | 1248 B，8 次 |

`EventRead` 测的是一次本机回环往返，主要是两次系统调用和 goroutine 唤醒，分配大部分来自基准里的客户端侧。原始结果见 [bench/results](../../../bench/zh/results/2026-12-21-microbench.md)。

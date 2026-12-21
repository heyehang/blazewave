# 2026-12-21：微基准

[English](../../results/2026-12-21-microbench.md) | 中文

Apple M1 Max（10 核），macOS 15.8.3，Go 1.27.4，`GOMAXPROCS=10`。

```sh
go test -run '^$' -bench 'BenchmarkEventRead|BenchmarkEventDispatch|BenchmarkReadSharedCtx' -benchmem -benchtime=200ms .
go test -run '^$' -bench 'BenchmarkAccept' -benchmem -count=3 .
```

| 基准                             | ns/op  | 吞吐       | B/op   | allocs/op |
| -------------------------------- | ------ | ---------- | ------ | --------- |
| `EventRead/payload_64`           | 54,894 | 1.17 MB/s  | 4,290  | 9         |
| `EventRead/payload_4096`         | 72,133 | 56.78 MB/s | 4,291  | 9         |
| `EventDispatch/handlers_1_mws_0` | 4.429  | —          | 0      | 0         |
| `EventDispatch/handlers_3_mws_0` | 8.632  | —          | 0      | 0         |
| `EventDispatch/handlers_3_mws_2` | 29.60  | —          | 80     | 1         |
| `ReadSharedCtx`                  | 764.5  | —          | 1,248  | 8         |
| `Accept/pool_8_buf_256`          | 6,458  | —          | 19,122 | 91        |
| `Accept/without_pool`            | 7,730  | —          | 27,319 | 93        |
| `AcceptConcurrent/pool_8`        | 7,953  | —          | 19,127 | 91        |
| `AcceptConcurrent/without_pool`  | 10,238 | —          | 27,326 | 93        |

说明：

- `EventRead` 是本机回环的单连接往返：客户端写一条消息，等服务端回调返回。主要成本是系统调用和 goroutine 唤醒；分配大部分在基准的客户端侧。它不是容量测试。
- `EventDispatch` 只测派发，不经过网络。无中间件时零分配；有中间件时每次派发分配一个 `EventArgs`。
- `ReadSharedCtx` 是 64 条客户端连接共享一个可取消 ctx 时每次读的开销。改为同一 ctx 只登记一次之前约 2.15 µs。
- `Accept` 系列取 3 次的中位数。它在进程内用 `httptest` 请求和 `net.Pipe` 完成升级，再用 `CloseNow` 关闭，测的是握手校验、建 `Conn`、启动读循环和拆除的成本，不含 TCP、TLS 和关闭握手。用缓冲池每次少分配约 8 KiB。这组基准修复前每次迭代等满 5 s 的关闭超时，旧结果作废。

# 2026-12-21: Microbenchmarks

English | [中文](../zh/results/2026-12-21-microbench.md)

Apple M1 Max (10 cores), macOS 15.8.3, Go 1.27.4, `GOMAXPROCS=10`.

```sh
go test -run '^$' -bench 'BenchmarkEventRead|BenchmarkEventDispatch|BenchmarkReadSharedCtx' -benchmem -benchtime=200ms .
go test -run '^$' -bench 'BenchmarkAccept' -benchmem -count=3 .
```

| Benchmark                        | ns/op  | Throughput | B/op   | allocs/op |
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

Notes:

- `EventRead` is a single-connection round trip over local loopback: the client writes one message and waits for the server callback to return. The main costs are system calls and goroutine wake-ups; most allocations are on the benchmark's client side. It is not a capacity test.
- `EventDispatch` measures dispatch only, without the network. With no middleware it allocates nothing; with middleware each dispatch allocates one `EventArgs`.
- `ReadSharedCtx` is the per-read overhead when 64 client connections share one cancelable ctx. Before the change to register a given ctx only once, it was about 2.15 µs.
- The `Accept` series reports the median of 3 runs. It completes the upgrade in process with an `httptest` request and `net.Pipe`, then closes with `CloseNow`. It measures the cost of handshake validation, creating the `Conn`, starting the read loop, and teardown; it does not include TCP, TLS or the close handshake. Using buffer pools saves about 8 KiB of allocation per iteration. Before the fix, each iteration of this benchmark waited out the full 5 s close timeout, so the old results are invalid.

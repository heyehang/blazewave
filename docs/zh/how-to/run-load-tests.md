# 运行压测

[English](../../how-to/run-load-tests.md) | 中文

本页给出 BlazeWave 自带的微基准和压测命令。结果和解读见 [bench/](../../../bench/zh/README.md)。

## 微基准

```sh
go test -run '^$' -bench 'BenchmarkEventRead|BenchmarkEventDispatch|BenchmarkReadSharedCtx' -benchmem -benchtime=200ms .
```

| 基准                     | 测什么                                             |
| ------------------------ | -------------------------------------------------- |
| `BenchmarkEventRead`     | 本机回环单连接：客户端写一条消息，等服务端回调返回 |
| `BenchmarkEventDispatch` | 只测事件派发，不经过网络；分无中间件和有中间件     |
| `BenchmarkReadSharedCtx` | 64 条客户端连接共享一个可取消 ctx 时的读开销       |
| `BenchmarkConn*`         | 连接读写的各种组合                                 |

`make bench` 通过 `ci/bench.sh` 跑更全的一组。

## 压测

压测代码在 `load` build tag 下，客户端在独立子进程里运行：

```sh
go test -tags load -run '^TestLoadEcho$' -v .       # 回显：64–1024 连接，64 B 和 4 KiB，含一个不读的慢客户端
go test -tags load -run '^TestLoadTransport$' -v .  # 传输矩阵：一次写给所有连接、固定速率、慢客户端
go test -tags load -run '^TestLoadScale$' -v .      # 1 万连接，3 轮
```

`LOAD_CLIENTS` 设置客户端子进程数（默认 1）。

连接数大时需要先放宽文件描述符上限：

```sh
ulimit -n 65536
```

macOS 还需要 `sudo sysctl -w kern.maxfiles=… kern.maxfilesperproc=…`；Linux 用 Pulse 仓库的 [server-tune.sh](https://github.com/heyehang/blazewave-pulse/blob/main/bench/server-tune.sh)。macOS 回环 TCP 的内核上限很低，测出来的往往是内核而不是库，见 [Pulse bench 的测量注意事项](https://github.com/heyehang/blazewave-pulse/blob/main/bench/zh/README.md#测量上的坑)。

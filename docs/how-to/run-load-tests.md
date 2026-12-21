# Run load tests

English | [中文](../zh/how-to/run-load-tests.md)

This page lists the commands for BlazeWave's built-in microbenchmarks and load tests. For results and interpretation, see [bench/](../../bench/README.md).

## Microbenchmarks

```sh
go test -run '^$' -bench 'BenchmarkEventRead|BenchmarkEventDispatch|BenchmarkReadSharedCtx' -benchmem -benchtime=200ms .
```

| Benchmark                | What it measures                                                                                                 |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------- |
| `BenchmarkEventRead`     | Single connection over local loopback: the client writes one message and waits for the server callback to return |
| `BenchmarkEventDispatch` | Event dispatch only, without the network; with and without middleware                                            |
| `BenchmarkReadSharedCtx` | Read overhead when 64 client connections share one cancelable ctx                                                |
| `BenchmarkConn*`         | Various combinations of connection reads and writes                                                              |

`make bench` runs a more complete set through `ci/bench.sh`.

## Load tests

The load test code is behind the `load` build tag, and clients run in separate child processes:

```sh
go test -tags load -run '^TestLoadEcho$' -v .       # echo: 64–1024 connections, 64 B and 4 KiB, including one slow client that does not read
go test -tags load -run '^TestLoadTransport$' -v .  # transport matrix: one write to all connections, fixed rate, slow clients
go test -tags load -run '^TestLoadScale$' -v .      # 10k connections, 3 rounds
```

`LOAD_CLIENTS` sets the number of client child processes (default 1).

With many connections, raise the file descriptor limit first:

```sh
ulimit -n 65536
```

macOS also needs `sudo sysctl -w kern.maxfiles=… kern.maxfilesperproc=…`; on Linux, use [server-tune.sh](https://github.com/heyehang/blazewave-pulse/blob/main/bench/server-tune.sh) from the Pulse repository. The kernel limits for loopback TCP on macOS are very low, so measurements there often reflect the kernel rather than the library; see [measurement caveats in Pulse bench](https://github.com/heyehang/blazewave-pulse/blob/main/bench/README.md#measurement-pitfalls).

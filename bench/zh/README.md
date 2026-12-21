# 压测

[English](../README.md) | 中文

本目录收录 BlazeWave 的基准结果。命令见 [运行压测](../../docs/zh/how-to/run-load-tests.md)，解读见 [性能特性](../../docs/zh/understanding/performance.md)。

## 现状

- **微基准**：有，见下表。
- **单独的容量压测**（每核吞吐、真实网络上的握手速率、1 万到 10 万空闲连接内存）：**还没有记录结果**。进程内的升级成本见微基准里的 `Accept`。`TestLoadEcho`、`TestLoadTransport`、`TestLoadScale` 可以跑，但还没有在固定环境下整理过。
- **作为传输层的容量**：来自上层 Pulse 的压测，服务端 4 核拐点约 40–61 万次投递/s，20 万连接每连接 Go 堆加栈约 15 KiB，见 [Pulse bench](https://github.com/heyehang/blazewave-pulse/blob/main/bench/zh/README.md)。
- **和其他库的同机对比**：没有做。计划见 [Pulse 的 Linux 服务器测试计划](https://github.com/heyehang/blazewave-pulse/blob/main/bench/zh/results/2026-12-20-linux-plan.md) 的 D、E 两项。

## 结果

| 日期 | 结果 | 环境 |
| --- | --- | --- |
| 2026-12-21 | [微基准](results/2026-12-21-microbench.md) | Apple M1 Max，Go 1.27.4 |

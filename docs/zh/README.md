# BlazeWave 文档

[English](../README.md) | 中文

BlazeWave 是 Go 的 WebSocket 库，改造自 [nhooyr/websocket](https://github.com/nhooyr/websocket)：事件驱动的服务端、可复用的缓冲池和共享心跳定时器，以及一次系统调用写出已编码帧的服务端快速路径。

文档按读者要做的事分成四类，每页只属于一类：

| 目录 | 什么时候看 | 页面 |
| --- | --- | --- |
| [start/](../start/) | 第一次用 BlazeWave | [快速上手](start/quickstart.md) |
| [how-to/](../how-to/) | 有一件具体的事要做 | [配置缓冲池和共享定时器](how-to/buffer-pools.md)、[配置心跳](how-to/heartbeat.md)、[写出预编码的帧](how-to/write-prebuilt-frames.md)、[运行压测](how-to/run-load-tests.md) |
| [reference/](../reference/) | 查一个确切的事实 | [选项](reference/options.md)、[连接与事件](reference/conn-and-events.md)、[错误](reference/errors.md) |
| [understanding/](../understanding/) | 想知道为什么这样设计 | [架构与时序](understanding/architecture.md)、[数据结构](understanding/data-structures.md)、[性能特性](understanding/performance.md)、[设计取舍](understanding/design-decisions.md) |

其他入口：

- 压测方法和结果：[bench/](../../bench/zh/README.md)
- 版本变化：[CHANGES.md](../../CHANGES_zh.md)
- 会话和广播层：[BlazeWave Pulse 文档](https://github.com/heyehang/blazewave-pulse/tree/main/docs)

# BlazeWave documentation

English | [中文](zh/README.md)

BlazeWave is a WebSocket library for Go, adapted from [nhooyr/websocket](https://github.com/nhooyr/websocket). It provides an event-driven server, reusable buffer pools and a shared heartbeat timer, and a server-side fast path that writes pre-encoded frames in a single system call.

The documentation is split into four categories by what the reader wants to do. Each page belongs to exactly one category:

| Directory | When to read it | Pages |
| --- | --- | --- |
| [start/](start/) | You are using BlazeWave for the first time | [Quick start](start/quickstart.md) |
| [how-to/](how-to/) | You have a specific task to do | [Configure buffer pools and shared timers](how-to/buffer-pools.md), [Configure heartbeats](how-to/heartbeat.md), [Write pre-encoded frames](how-to/write-prebuilt-frames.md), [Run load tests](how-to/run-load-tests.md) |
| [reference/](reference/) | You need to look up an exact fact | [Options](reference/options.md), [Connections and events](reference/conn-and-events.md), [Errors](reference/errors.md) |
| [understanding/](understanding/) | You want to know why it is designed this way | [Architecture and sequence](understanding/architecture.md), [Data structures](understanding/data-structures.md), [Performance characteristics](understanding/performance.md), [Design trade-offs](understanding/design-decisions.md) |

Other entry points:

- Load test methods and results: [bench/](../bench/README.md)
- Changes: [CHANGES.md](../CHANGES.md)
- Session and broadcast layer: [BlazeWave Pulse documentation](https://github.com/heyehang/blazewave-pulse/tree/main/docs)

# Load tests

English | [中文](zh/README.md)

This directory collects BlazeWave benchmark results. For the commands, see [Run load tests](../docs/how-to/run-load-tests.md). For interpretation, see [Performance characteristics](../docs/understanding/performance.md).

## Status

- **Microbenchmarks**: available; see the table below.
- **Standalone capacity load tests** (per-core throughput, handshake rate over a real network, memory for 10k to 100k idle connections): **no results recorded yet**. For in-process upgrade cost, see `Accept` in the microbenchmarks. `TestLoadEcho`, `TestLoadTransport` and `TestLoadScale` can be run, but their results have not yet been collected in a fixed environment.
- **Capacity as a transport layer**: from load tests of the upper-layer Pulse. On a 4-core server the knee is about 400k–610k deliveries/s, and at 200k connections the Go heap plus stack is about 15 KiB per connection; see [Pulse bench](https://github.com/heyehang/blazewave-pulse/blob/main/bench/README.md).
- **Same-machine comparison with other libraries**: not done. For the plan, see items D and E of [Pulse's Linux server test plan](https://github.com/heyehang/blazewave-pulse/blob/main/bench/results/2026-12-20-linux-plan.md).

## Results

| Date | Result | Environment |
| --- | --- | --- |
| 2026-12-21 | [Microbenchmarks](results/2026-12-21-microbench.md) | Apple M1 Max, Go 1.27.4 |

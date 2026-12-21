# Configure heartbeats

English | [中文](../zh/how-to/heartbeat.md)

This page explains how to make the server actively detect connections that have gone away without sending a close frame.

## Enable heartbeats

Heartbeats are disabled by default. Set the interval and timeout in the server options:

```go
server := blazewave.NewServer(
	blazewave.WithServerHeartbeatInterval(30*time.Second),
	blazewave.WithServerHeartbeatTimeout(10*time.Second),
	blazewave.WithServerHeartbeatTimer(timer.NewTimer(1024)),
)
```

Rules:

- A ping is sent every `interval`.
- Timing starts when the ping is sent. Receiving a pong **or any data frame** within `timeout` counts as alive.
- On timeout, the connection is closed immediately (`CloseNow`) and `OnDisconnect` fires.
- A failed ping write is treated as a timeout.

**Always pass a shared timer.** Without one, each connection with heartbeats enabled creates its own timer, which adds a long-lived goroutine.

## Per-connection adjustments

```go
conn.SetHeartbeat(15*time.Second, 5*time.Second)
conn.DisableHeartbeat()
conn.EnableHeartbeat() // 30 s interval, 10 s timeout

enabled, interval, timeout, lastPong, failed := conn.GetHeartbeatStatus()
```

## Choosing values

| Scenario                                                     | Interval                                                     | Timeout |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------- |
| Behind a load balancer (idle timeout is commonly 60 s)       | Less than the load balancer's idle timeout, for example 30 s | 10 s    |
| Mobile networks where disconnects should be detected quickly | 10–15 s                                                      | 5–10 s  |
| Very many connections with tight CPU                         | Use a longer interval; each ping is one write system call    | —       |

`interval` can be larger than `timeout`; the two are timed independently.

## Implementation notes

The timer callback only makes decisions, and the ping is written in a temporary goroutine. So a stuck peer does not delay heartbeats for other connections on the same timer shard. For the state machine, see [Architecture and sequence: heartbeat](../understanding/architecture.md#heartbeat).

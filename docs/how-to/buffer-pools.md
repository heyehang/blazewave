# Configure buffer pools and shared timers

English | [中文](../zh/how-to/buffer-pools.md)

This page explains how to reuse read and write buffers and share heartbeat timers when you have many connections, and how to assign a different pool shard to each connection.

## Without pools

Each connection allocates its own 4 KiB read buffer and 4 KiB write buffer and holds them for as long as it is alive. With heartbeats enabled, each connection also has its own timer goroutine. This is fine up to a few thousand connections.

## One pool for all connections

```go
rPool := pool.NewPool(64, 4096) // pre-allocate 64 4 KiB buffers, add more when they run out
wPool := pool.NewPool(64, 8192)
hb := timer.NewTimer(1024)      // one min-heap + one goroutine

server := blazewave.NewServer(
	blazewave.WithServerReaderPool(rPool),
	blazewave.WithServerWriterPool(wPool),
	blazewave.WithServerHeartbeatTimer(hb),
	blazewave.WithServerHeartbeatInterval(30*time.Second),
	blazewave.WithServerHeartbeatTimeout(10*time.Second),
)
```

Effects:

- **Read buffers** are borrowed from the pool and returned when the connection closes. Each connection still holds one for its lifetime, sized to the pool's buffer size. Frames larger than the buffer are still read in full.
- **Write buffers** on the server are borrowed only for the duration of the generic write path (control frames, writes with a deadline, compression) and returned when the write finishes. Plain writes use the direct-write fast path and do not need one.
- **Heartbeats** are scheduled on the shared min-heap, and all connections share one goroutine.

## Per-connection shards: `RingPool` and `AcceptWithPools`

When all connections contend for one pool's lock, the lock becomes a hot spot. `RingPool` splits the read pool, write pool and timer into multiple shards, and each shard is allocated only on first use:

```go
rp := pool.NewRingPool(pool.WithBufferSize(4096, 0)) // 4 KiB read buffers, write buffers keep the default 8 KiB
defer rp.Close()                                      // stop the timer shards that have been started

var next atomic.Uint32
http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
	i := int(next.Add(1))
	_, err := server.AcceptWithPools(w, r, &blazewave.DynamicPools{
		ReaderPool:     rp.Reader(i),
		WriterPool:     rp.Writer(i),
		HeartbeatTimer: rp.Timer(i),
	})
	if err != nil {
		log.Printf("accept: %v", err)
	}
})
```

The defaults are 32 shards, 32 8 KiB buffers per read or write shard, and a capacity of 2048 per timer shard. The shard count is rounded up to a power of 2.

## Initialize the connection before the read loop starts

The read loop has already started before `AcceptWithPools` returns. If you need to attach data to the connection before the first message arrives (for example, to register a session), use `Init`:

```go
_, err := server.AcceptWithPools(w, r, &blazewave.DynamicPools{
	ReaderPool: rp.Reader(i),
	Init: func(c *blazewave.Conn) {
		c.Metadata.Set("user", userID)
	},
})
```

`Init` runs synchronously, and the read loop starts only after it finishes. Initialization done after `Accept` returns is not guaranteed to be visible to the first messages to arrive or to the callback for an immediate disconnect.

## Choosing sizes

| Situation                       | Recommendation                                                                                                    |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| Messages are mostly under 2 KiB | Read buffer of 2048 or 4096                                                                                       |
| Many large messages             | Read buffer of 8192 or more, to reduce read system calls                                                          |
| More than 100k connections      | Read buffers are one of the main memory costs; take the smallest acceptable value according to the two rows above |

For the breakdown of per-connection memory, see [Data structures: resources held per connection](../understanding/data-structures.md#resources-held-per-connection).

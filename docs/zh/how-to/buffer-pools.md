# 配置缓冲池和共享定时器

[English](../../how-to/buffer-pools.md) | 中文

本页说明连接数多时怎样复用读写缓冲、共享心跳定时器，以及怎样为每条连接分配不同的池分片。

## 不配池时

每条连接各自分配 4 KiB 读缓冲和 4 KiB 写缓冲，连接存活期间一直占用。开了心跳时，每条连接还有自己的一个定时器 goroutine。几千条连接以内这样没有问题。

## 给所有连接一个池

```go
rPool := pool.NewPool(64, 4096) // 先分配 64 个 4 KiB 缓冲，不够时再加
wPool := pool.NewPool(64, 8192)
hb := timer.NewTimer(1024)      // 一个最小堆 + 一个 goroutine

server := blazewave.NewServer(
	blazewave.WithServerReaderPool(rPool),
	blazewave.WithServerWriterPool(wPool),
	blazewave.WithServerHeartbeatTimer(hb),
	blazewave.WithServerHeartbeatInterval(30*time.Second),
	blazewave.WithServerHeartbeatTimeout(10*time.Second),
)
```

效果：

- **读缓冲**从池里借，连接关闭时归还。每条连接仍然常驻一个，大小就是池的缓冲大小。比缓冲大的帧照样能完整读到。
- **写缓冲**在服务端只在通用写路径（控制帧、带截止时间的写、压缩）期间借用，写完归还。普通写走直写快路径，不用它。
- **心跳**挂在共享的最小堆上，所有连接共用一个 goroutine。

## 按连接分片：`RingPool` 和 `AcceptWithPools`

所有连接抢一个池的锁会成为热点。`RingPool` 把读池、写池、定时器各分成多个分片，每个分片在第一次使用时才分配：

```go
rp := pool.NewRingPool(pool.WithBufferSize(4096, 0)) // 读缓冲 4 KiB，写缓冲保持默认 8 KiB
defer rp.Close()                                      // 停止已启动的定时器分片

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

默认 32 个分片，每个读写分片 32 个 8 KiB 缓冲，每个定时器分片容量 2048。分片数会向上取 2 的幂。

## 在读循环启动前初始化连接

读循环在 `AcceptWithPools` 返回之前就已启动。如果要在第一条消息到达前往连接上挂数据（例如登记会话），用 `Init`：

```go
_, err := server.AcceptWithPools(w, r, &blazewave.DynamicPools{
	ReaderPool: rp.Reader(i),
	Init: func(c *blazewave.Conn) {
		c.Metadata.Set("user", userID)
	},
})
```

`Init` 同步执行，执行完才启动读循环。在 `Accept` 返回后才做的初始化，对最先到达的消息和立即断开的回调不一定可见。

## 怎么选大小

| 情况                  | 建议                                           |
| --------------------- | ---------------------------------------------- |
| 消息基本在 2 KiB 以内 | 读缓冲 2048 或 4096                            |
| 大消息多              | 读缓冲 8192 以上，减少读系统调用               |
| 10 万以上连接         | 读缓冲是主要内存之一，按上面两条取最小可接受值 |

每连接内存的构成见 [数据结构：每连接持有的资源](../understanding/data-structures.md#每连接持有的资源)。

# 快速上手

[English](../../start/quickstart.md) | 中文

本页带你写一个回显服务端和一个客户端，各约 20 行。需要 Go 1.27 以上。

## 1. 安装

```sh
go get github.com/heyehang/blazewave/v2
```

## 2. 服务端

```go
package main

import (
	"context"
	"log"
	"net/http"

	"github.com/heyehang/blazewave/v2"
)

func main() {
	server := blazewave.NewServer()

	server.OnTextMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
		return conn.Write(ctx, blazewave.MessageText, payload)
	})

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		if _, err := server.Accept(w, r); err != nil {
			log.Printf("accept: %v", err)
		}
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
```

三点和其他 Go WebSocket 库不同：

- `Accept` 立即返回，连接由 BlazeWave 的读 goroutine 持有。**不要在 handler 里 `defer conn.Close`**，handler 返回后连接仍然存活。
- 消息通过回调送达。服务端连接上再调用 `conn.Read` 会返回 `ErrEventLoopOwnsRead`。
- 回调里的 `payload` 在回调返回后会被下一条消息覆盖。要保留就先拷贝。

## 3. 客户端

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/heyehang/blazewave/v2"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, _, err := blazewave.NewClient().Dial(ctx, "ws://localhost:8080/ws")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(blazewave.StatusNormalClosure, "")

	if err := conn.Write(ctx, blazewave.MessageText, []byte("hello")); err != nil {
		log.Fatal(err)
	}
	_, payload, err := conn.Read(ctx)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("got %s", payload)
}
```

客户端连接用 `Read` 收消息。在非 WASM 平台上，客户端的 `OnTextMessage` 等消息回调不会被调用，`OnConnect` 和 `OnDisconnect` 会。

## 4. 运行

```sh
go run ./server &
go run ./client
```

客户端打印 `got hello`。

## 下一步

- 连接多时复用缓冲：[配置缓冲池和共享定时器](../how-to/buffer-pools.md)
- 检测死连接：[配置心跳](../how-to/heartbeat.md)
- 需要会话、广播：[BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse)

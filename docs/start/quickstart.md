# Quick start

English | [中文](../zh/start/quickstart.md)

This page walks you through writing an echo server and a client, about 20 lines each. It requires Go 1.27 or later.

## 1. Install

```sh
go get github.com/heyehang/blazewave/v2
```

## 2. Server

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

Three things differ from other Go WebSocket libraries:

- `Accept` returns immediately, and the connection is owned by BlazeWave's read goroutine. **Do not `defer conn.Close` in the handler.** The connection stays alive after the handler returns.
- Messages are delivered through callbacks. Calling `conn.Read` on a server connection returns `ErrEventLoopOwnsRead`.
- The `payload` passed to a callback is overwritten by the next message after the callback returns. Copy it first if you need to keep it.

## 3. Client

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

Client connections receive messages with `Read`. On non-WASM platforms, client message callbacks such as `OnTextMessage` are not called; `OnConnect` and `OnDisconnect` are.

## 4. Run

```sh
go run ./server &
go run ./client
```

The client prints `got hello`.

## Next steps

- Reuse buffers when you have many connections: [Configure buffer pools and shared timers](../how-to/buffer-pools.md)
- Detect dead connections: [Configure heartbeats](../how-to/heartbeat.md)
- Sessions and broadcast: [BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse)

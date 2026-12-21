//go:build !js

package blazewave

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"
)

func BenchmarkEventRead(b *testing.B) {
	for _, size := range []int{64, 4096} {
		b.Run(fmt.Sprintf("payload_%d", size), func(b *testing.B) {
			payload := bytes.Repeat([]byte("a"), size)
			done := make(chan struct{}, 1)
			server := NewServer()
			server.OnBinaryMessage(func(ctx context.Context, conn *Conn, p []byte) error {
				done <- struct{}{}
				return nil
			})

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := server.Accept(w, r); err != nil {
					b.Errorf("accept: %v", err)
				}
			})}
			go func() { _ = httpServer.Serve(ln) }()
			defer httpServer.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
			if err != nil {
				b.Fatal(err)
			}
			defer client.CloseNow()

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := client.Write(ctx, MessageBinary, payload); err != nil {
					b.Fatal(err)
				}
				select {
				case <-done:
				case <-ctx.Done():
					b.Fatal(ctx.Err())
				}
			}
		})
	}
}

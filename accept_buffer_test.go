//go:build !js

package blazewave_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/core/pool"
	"github.com/heyehang/blazewave/v2/internal/test/wstest"
)

func TestAcceptKeepsBytesBufferedWithUpgrade(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := blazewave.Accept(w, r, nil)
		if err != nil {
			got <- "accept: " + err.Error()
			return
		}
		defer c.CloseNow()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, b, err := c.Read(ctx)
		if err != nil {
			got <- "read: " + err.Error()
			return
		}
		got <- string(b)
	}))
	defer srv.Close()

	nc, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	req := "GET / HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
	mask := [4]byte{1, 2, 3, 4}
	frame := []byte{0x81, 0x80 | 2, mask[0], mask[1], mask[2], mask[3], 'h' ^ mask[0], 'i' ^ mask[1]}
	if _, err := nc.Write(append([]byte(req), frame...)); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		if msg != "hi" {
			t.Fatalf("server got %q, want %q", msg, "hi")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server never received the frame sent with the upgrade request")
	}
}

func TestAcceptInitRunsBeforeReadLoop(t *testing.T) {
	server := blazewave.NewServer()
	got := make(chan string, 1)
	server.OnBinaryMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
		v, _ := conn.Metadata.Get("user")
		got <- v
		return nil
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = server.AcceptWithPools(w, r, &blazewave.DynamicPools{Init: func(c *blazewave.Conn) {
			c.Metadata.Set("user", "u1")
		}})
	}))
	defer srv.Close()

	nc, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	req := "GET / HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
	frame := []byte{0x82, 0x80 | 2, 0, 0, 0, 0, 'h', 'i'}
	if _, err := nc.Write(append([]byte(req), frame...)); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if v != "u1" {
			t.Fatalf("handler saw Metadata user=%q, want u1", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first frame never reached the handler")
	}
}

func TestServerWriteBufferIsBorrowed(t *testing.T) {
	writers := pool.NewPool(4, 4096)
	c1, c2 := wstest.Pipe(nil, &blazewave.AcceptOptions{CommonOptions: blazewave.CommonOptions{WriterPool: writers}})
	defer c1.CloseNow()
	defer c2.CloseNow()

	if c2.GetBwBuf() != nil {
		t.Fatal("server conn holds a write buffer before any buffered write")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		errCh := make(chan error, 1)
		go func() { errCh <- c2.Write(ctx, blazewave.MessageText, []byte("buffered")) }()
		_, b, err := c1.Read(ctx)
		if err != nil || string(b) != "buffered" {
			t.Fatalf("read %q, %v", b, err)
		}
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
		if c2.GetBwBuf() != nil {
			t.Fatalf("write %d: buffer not returned after flush", i)
		}
	}
}

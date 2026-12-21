//go:build !js

package blazewave

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestWritePartsAndBatch(t *testing.T) {
	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept: %v", err)
				return
			}
			accepted <- conn
		}),
	}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })

	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}

	large := bytes.Repeat([]byte("x"), 800)
	if err := serverConn.WriteParts(ctx, MessageBinary, []byte("hdr-"), large); err != nil {
		t.Fatal(err)
	}
	_, got, err := client.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, append([]byte("hdr-"), large...)) {
		t.Fatalf("parts payload mismatch: %d bytes", len(got))
	}

	frames := [][][]byte{
		{[]byte("one")},
		{[]byte("tw"), []byte("o")},
		{[]byte("three")},
	}
	if err := serverConn.WriteFrameBatch(ctx, MessageBinary, frames); err != nil {
		t.Fatal(err)
	}
	want := []string{"one", "two", "three"}
	for _, msg := range want {
		_, got, err = client.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != msg {
			t.Fatalf("batch payload = %q, want %q", got, msg)
		}
	}
}

func TestWriteFrameAndDeadline(t *testing.T) {
	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept: %v", err)
				return
			}
			accepted <- conn
		}),
	}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, _, err := Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseNow() })

	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-ctx.Done():
		t.Fatal("accept timed out")
	}

	if err := serverConn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	frame := AppendServerFrame(nil, MessageBinary, []byte("shared-frame"))
	if err := serverConn.WriteFrame(context.Background(), frame); err != nil {
		t.Fatal(err)
	}
	_, got, err := client.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "shared-frame" {
		t.Fatalf("payload = %q", got)
	}
	frames := [][]byte{
		AppendServerFrame(nil, MessageBinary, []byte("one")),
		AppendServerFrame(nil, MessageBinary, []byte("two")),
	}
	if err := serverConn.WriteFrames(context.Background(), frames); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"one", "two"} {
		_, got, err = client.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("payload = %q, want %q", got, want)
		}
	}
	if err := serverConn.WriteFrameBatch(context.Background(), MessageBinary, [][][]byte{
		{[]byte("batch-a")},
		{[]byte("batch-b")},
	}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"batch-a", "batch-b"} {
		_, got, err = client.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("payload = %q, want %q", got, want)
		}
	}
	large := AppendServerFrame(nil, MessageBinary, bytes.Repeat([]byte("z"), 600))
	if err := serverConn.WriteFrames(context.Background(), [][]byte{large, large}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		_, got, err = client.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 600 {
			t.Fatalf("large payload = %d", len(got))
		}
	}
	if err := serverConn.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
}

func TestFrameBufPoolReuses(t *testing.T) {
	first := defaultFrameBufs.acquire(1500)
	defaultFrameBufs.release(first)
	second := defaultFrameBufs.acquire(1500)
	if cap(first) != cap(second) || &first[:1][0] != &second[:1][0] {
		t.Fatal("frame buffer was not reused from the free list")
	}
	defaultFrameBufs.release(second)
}

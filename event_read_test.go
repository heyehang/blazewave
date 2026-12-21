//go:build !js

package blazewave

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestEventLoopReadsDataFrames(t *testing.T) {
	got := make(chan []byte, 8)
	var aliased []byte
	server := NewServer()
	server.OnBinaryMessage(func(ctx context.Context, conn *Conn, payload []byte) error {
		if aliased == nil && bytes.Equal(payload, []byte("aaaaaaaa")) {
			aliased = payload
		}
		copied := append([]byte(nil), payload...)
		got <- copied
		return nil
	})

	accepted := make(chan *Conn, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := server.Accept(w, r)
			if err != nil {
				t.Errorf("accept: %v", err)
				return
			}
			select {
			case accepted <- conn:
			default:
			}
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
	_, _, err = serverConn.Read(ctx)
	if !errors.Is(err, ErrEventLoopOwnsRead) {
		t.Fatalf("Read err = %v, want ErrEventLoopOwnsRead", err)
	}

	if err := client.Write(ctx, MessageBinary, []byte("aaaaaaaa")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-ctx.Done():
		t.Fatal("timeout waiting for first message")
	}
	if err := client.Write(ctx, MessageBinary, []byte("bbbbbbbb")); err != nil {
		t.Fatal(err)
	}
	select {
	case gotMsg := <-got:
		if string(gotMsg) != "bbbbbbbb" {
			t.Fatalf("second payload = %q", gotMsg)
		}
	case <-ctx.Done():
		t.Fatal("timeout waiting for second message")
	}
	if string(aliased) == "aaaaaaaa" {
		t.Fatal("event payload was still valid after the handler returned")
	}

	cases := [][]byte{
		bytes.Repeat([]byte("b"), 126),
		bytes.Repeat([]byte("c"), 4096),
		bytes.Repeat([]byte("d"), defaultReadLimit),
	}
	for _, msg := range cases {
		if err := client.Write(ctx, MessageBinary, msg); err != nil {
			t.Fatalf("write %d: %v", len(msg), err)
		}
		select {
		case gotMsg := <-got:
			if !bytes.Equal(gotMsg, msg) {
				t.Fatalf("len %d: payload mismatch", len(msg))
			}
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %d byte message", len(msg))
		}
	}

	part1 := bytes.Repeat([]byte("e"), 100)
	part2 := bytes.Repeat([]byte("f"), 100)
	if _, err := client.writeFrame(ctx, false, false, opBinary, part1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.writeFrame(ctx, true, false, opContinuation, part2); err != nil {
		t.Fatal(err)
	}
	wantFrag := append(append([]byte(nil), part1...), part2...)
	select {
	case gotMsg := <-got:
		if !bytes.Equal(gotMsg, wantFrag) {
			t.Fatalf("fragmented payload len=%d", len(gotMsg))
		}
	case <-ctx.Done():
		t.Fatal("timeout waiting for fragmented message")
	}

	if string(aliased) == "aaaaaaaa" {
		t.Fatal("event payload was still valid after the handler returned")
	}
}

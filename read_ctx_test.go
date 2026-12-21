//go:build !js

package blazewave_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/internal/test/wstest"
)

func writeAsync(t *testing.T, c *blazewave.Conn, msg string) <-chan error {
	t.Helper()
	ch := make(chan error, 1)
	go func() { ch <- c.Write(context.Background(), blazewave.MessageText, []byte(msg)) }()
	return ch
}

func readMsg(t *testing.T, c *blazewave.Conn, ctx context.Context, want string) {
	t.Helper()
	_, b, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(b) != want {
		t.Fatalf("read %q, want %q", b, want)
	}
}

func TestReadCtxCancelAfterReadKeepsConn(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithCancel(context.Background())
	for i := 0; i < 50; i++ {
		done := writeAsync(t, c2, "a")
		readMsg(t, c1, ctx, "a")
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	time.Sleep(20 * time.Millisecond)

	done := writeAsync(t, c2, "after")
	readMsg(t, c1, context.Background(), "after")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReadCtxCancelDuringReadCloses(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c2.CloseNow()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, _, err := c1.Read(ctx)
		errCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("read returned nil after cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not return after cancel")
	}
	if err := c1.Write(context.Background(), blazewave.MessageText, []byte("x")); err == nil {
		t.Fatal("write succeeded on a connection closed by read cancel")
	}
}

func TestReadCtxAlreadyCancelledKeepsConn(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := c1.Read(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("read with cancelled ctx: %v", err)
	}
	done := writeAsync(t, c2, "ok")
	readMsg(t, c1, context.Background(), "ok")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReadCtxStaleCtxCancelIgnored(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c2.CloseNow()

	ctxA, cancelA := context.WithCancel(context.Background())
	done := writeAsync(t, c2, "a")
	readMsg(t, c1, ctxA, "a")
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	ctxB, cancelB := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, b, err := c1.Read(ctxB)
		if err == nil && string(b) != "b" {
			err = errors.New("unexpected payload " + string(b))
		}
		errCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelA()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-errCh:
		t.Fatalf("read on ctxB returned after cancelling ctxA: %v", err)
	default:
	}
	if err := <-writeAsync(t, c2, "b"); err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	go func() {
		_, _, err := c1.Read(ctxB)
		errCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelB()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("read returned nil after cancelling ctxB")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not return after cancelling ctxB")
	}
}

// A ctx cancelled right after its read fires its callback asynchronously,
// possibly while the next read on a new ctx is already in flight; the stale
// callback must not close the connection.
func TestReadCtxCancelThenNewCtxKeepsConn(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	const n = 3000
	go func() {
		for i := 0; i < n; i++ {
			if c2.Write(context.Background(), blazewave.MessageText, []byte("x")) != nil {
				return
			}
		}
	}()
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		_, _, err := c1.Read(ctx)
		cancel()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
}

// BenchmarkReadSharedCtx reads on many connections that share one
// cancellable context, the way a client process passes its run context.
func BenchmarkReadSharedCtx(b *testing.B) {
	const conns = 64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	readers := make([]*blazewave.Conn, conns)
	writers := make([]*blazewave.Conn, conns)
	for i := range readers {
		readers[i], writers[i] = wstest.Pipe(nil, nil)
	}
	defer func() {
		for i := range readers {
			readers[i].CloseNow()
			writers[i].CloseNow()
		}
	}()
	msg := []byte("0123456789abcdef")
	per := b.N/conns + 1
	b.ResetTimer()
	var wg sync.WaitGroup
	for i := 0; i < conns; i++ {
		wg.Add(2)
		go func(w *blazewave.Conn) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				if w.Write(context.Background(), blazewave.MessageBinary, msg) != nil {
					return
				}
			}
		}(writers[i])
		go func(r *blazewave.Conn) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				if _, _, err := r.Read(ctx); err != nil {
					return
				}
			}
		}(readers[i])
	}
	wg.Wait()
}

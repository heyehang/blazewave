//go:build !js

package blazewave_test

import (
	"context"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/internal/test/wstest"
)

// The pipe is synchronous, so a write blocks until the peer reads; the client
// here never reads, which stands in for a slow peer.
func TestControlWriteNotStuckBehindStalledWrite(t *testing.T) {
	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()

	stalled := make(chan error, 1)
	go func() { stalled <- c2.WriteFrame(context.Background(), []byte{0x82, 2, 'h', 'i'}) }()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-stalled:
		t.Fatalf("write was expected to block on the unread pipe, got %v", err)
	default:
	}

	for name, write := range map[string]func(context.Context) error{
		"ping":  func(ctx context.Context) error { return c2.Ping(ctx) },
		"write": func(ctx context.Context) error { return c2.Write(ctx, blazewave.MessageText, []byte("x")) },
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- write(ctx) }()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("%s succeeded behind a stalled write", name)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s ignored its ctx while waiting behind a stalled write", name)
		}
		cancel()
	}

	c2.CloseNow()
	select {
	case <-stalled:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled write did not return after close")
	}
}

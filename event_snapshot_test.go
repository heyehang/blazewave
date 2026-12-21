package blazewave

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

func TestEventZeroValueDispatch(t *testing.T) {
	var e Event
	ctx := context.Background()
	if err := e.handleMessage(ctx, nil, MessageBinary, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.handleDisconnect(ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestEventMiddlewareAddedAfterHandlers(t *testing.T) {
	e := NewEvent()
	var order []string
	e.OnBinaryMessage(func(ctx context.Context, conn *Conn, p []byte) error {
		order = append(order, "handler:"+string(p))
		return nil
	})
	for _, name := range []string{"outer", "inner"} {
		e.Use(func(next HandlerFunc) HandlerFunc {
			return func(ctx context.Context, args *EventArgs) error {
				order = append(order, name)
				return next(ctx, args)
			}
		})
	}

	if err := e.handleMessage(context.Background(), nil, MessageBinary, []byte("x")); err != nil {
		t.Fatal(err)
	}
	want := []string{"outer", "inner", "handler:x"}
	if len(order) != len(want) {
		t.Fatalf("order = %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v", order)
		}
	}
}

func TestEventRegisterWhileDispatching(t *testing.T) {
	e := NewEvent()
	var calls atomic.Int64
	h := func(ctx context.Context, conn *Conn, p []byte) error {
		calls.Add(1)
		return nil
	}
	e.OnBinaryMessage(h)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = e.handleMessage(context.Background(), nil, MessageBinary, nil)
				}
			}
		}()
	}
	for i := 0; i < 100; i++ {
		e.OnBinaryMessage(h)
		e.Use(func(next HandlerFunc) HandlerFunc { return next })
	}
	close(stop)
	wg.Wait()

	calls.Store(0)
	if err := e.handleMessage(context.Background(), nil, MessageBinary, nil); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 101 {
		t.Fatalf("calls = %d, want 101", got)
	}
}

func TestEventDispatchWithoutMiddlewareDoesNotAllocate(t *testing.T) {
	e := NewEvent()
	e.OnBinaryMessage(func(ctx context.Context, conn *Conn, p []byte) error { return nil })
	ctx := context.Background()
	payload := []byte("x")
	allocs := testing.AllocsPerRun(100, func() {
		_ = e.handleMessage(ctx, nil, MessageBinary, payload)
	})
	if allocs != 0 {
		t.Fatalf("allocs = %v", allocs)
	}
}

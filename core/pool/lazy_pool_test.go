package pool

import (
	"runtime"
	"testing"
	"time"
)

func TestRingPoolAllocatesOnUse(t *testing.T) {
	ring := NewRingPool()
	r0 := ring.Reader(0)
	r1 := ring.Reader(1)
	if r0 == nil || ring.Writer(0) == nil || ring.Timer(0) == nil {
		t.Fatal("shard lookup returned nil")
	}
	if r0 != ring.Reader(0) {
		t.Fatal("reader shard was not stable")
	}
	if r0 == r1 {
		t.Fatal("distinct indexes shared a shard")
	}
	buf := ring.Reader(0).Get()
	if buf == nil || len(buf.Bytes()) != 8192 {
		t.Fatalf("buffer len = %d", len(buf.Bytes()))
	}
	ring.Reader(0).Put(buf)
}

func TestNextPowerOfTwo(t *testing.T) {
	for _, tc := range []struct{ in, want int }{
		{-1, 1}, {0, 1}, {1, 1}, {2, 2}, {3, 4}, {31, 32}, {32, 32}, {33, 64}, {64, 64},
	} {
		if got := nextPowerOfTwo(tc.in); got != tc.want {
			t.Errorf("nextPowerOfTwo(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestRingPoolDefaultShards(t *testing.T) {
	ring := NewRingPool()
	if len(ring.readers) != 32 || len(ring.writers) != 32 || len(ring.timers) != 32 {
		t.Fatalf("shards = %d/%d/%d, want 32/32/32", len(ring.readers), len(ring.writers), len(ring.timers))
	}
}

func TestRingPoolCloseStopsTimers(t *testing.T) {
	before := runtime.NumGoroutine()
	ring := NewRingPool()
	for i := 0; i < 8; i++ {
		ring.Timer(i)
	}
	if got := runtime.NumGoroutine(); got < before+8 {
		t.Fatalf("goroutines = %d, want at least %d", got, before+8)
	}
	ring.Close()
	ring.Close()
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("goroutines after Close = %d, want <= %d", got, before)
	}
	if td := ring.Timer(20).Add(time.Second, func() {}); td != nil {
		t.Fatal("Add on a closed, never started shard returned an entry")
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("Timer after Close started a goroutine: %d > %d", got, before)
	}
}

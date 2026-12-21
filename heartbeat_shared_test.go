//go:build !js

package blazewave_test

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/core/timer"
	"github.com/heyehang/blazewave/v2/internal/test/wstest"
)

type heartbeatPair struct {
	client, server *blazewave.Conn
}

func openHeartbeatPairs(t *testing.T, n int, shared *timer.Timer, interval, timeout time.Duration, readClient func(i int) bool) []heartbeatPair {
	t.Helper()
	pairs := make([]heartbeatPair, n)
	for i := range pairs {
		opts := &blazewave.AcceptOptions{}
		if interval > 0 {
			opts.HeartbeatInterval = interval
			opts.HeartbeatTimeout = timeout
			opts.HeartbeatTimer = shared
		}
		c, s := wstest.Pipe(nil, opts)
		if c == nil || s == nil {
			t.Fatalf("pipe %d failed", i)
		}
		pairs[i] = heartbeatPair{client: c, server: s}
		go drain(s)
		if readClient == nil || readClient(i) {
			go drain(c)
		}
	}
	return pairs
}

func drain(c *blazewave.Conn) {
	for {
		if _, _, err := c.Read(context.Background()); err != nil {
			return
		}
	}
}

func closePairs(pairs []heartbeatPair) {
	for _, p := range pairs {
		_ = p.client.CloseNow()
		_ = p.server.CloseNow()
	}
}

func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		time.Sleep(20 * time.Millisecond)
		m := runtime.NumGoroutine()
		if m == n {
			return m
		}
		n = m
	}
	return n
}

// Heartbeats must not leave a goroutine parked per connection on either side.
func TestHeartbeatNoParkedGoroutines(t *testing.T) {
	const n = 50
	shared := timer.NewTimer(4)
	defer shared.Stop()

	base := settledGoroutines()
	plain := openHeartbeatPairs(t, n, nil, 0, 0, nil)
	time.Sleep(200 * time.Millisecond)
	plainDelta := settledGoroutines() - base
	closePairs(plain)
	settledGoroutines()

	base = settledGoroutines()
	beating := openHeartbeatPairs(t, n, shared, 20*time.Millisecond, 200*time.Millisecond, nil)
	defer closePairs(beating)
	time.Sleep(300 * time.Millisecond)
	beatDelta := settledGoroutines() - base
	t.Logf("goroutines per %d pairs: without heartbeat %d, with heartbeat %d", n, plainDelta, beatDelta)
	if beatDelta > plainDelta+n/10 {
		t.Fatalf("heartbeat added %d goroutines for %d pairs", beatDelta-plainDelta, n)
	}
	for i, p := range beating {
		if _, _, _, _, failed := p.server.GetHeartbeatStatus(); failed {
			t.Fatalf("pair %d heartbeat failed while the peer answers", i)
		}
	}
}

// A peer that never reads must not delay heartbeats of other connections on
// the same timer shard.
func TestHeartbeatStalledPeerIsolated(t *testing.T) {
	shared := timer.NewTimer(1)
	defer shared.Stop()
	pairs := openHeartbeatPairs(t, 6, shared, 20*time.Millisecond, 100*time.Millisecond, func(i int) bool { return i != 0 })
	defer closePairs(pairs)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, _, _, failed := pairs[0].server.GetHeartbeatStatus(); failed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, _, _, failed := pairs[0].server.GetHeartbeatStatus(); !failed {
		t.Fatal("stalled peer was not detected")
	}
	time.Sleep(300 * time.Millisecond)
	for i, p := range pairs[1:] {
		if _, _, _, lastPong, failed := p.server.GetHeartbeatStatus(); failed || time.Since(lastPong) > 100*time.Millisecond {
			t.Fatalf("healthy pair %d: failed=%v last pong %s ago", i+1, failed, time.Since(lastPong))
		}
	}
}

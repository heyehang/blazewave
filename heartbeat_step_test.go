//go:build !js

package blazewave

import (
	"bytes"
	"io"
	"testing"
	"time"

	internalbufio "github.com/heyehang/blazewave/v2/internal/bufio"
)

func TestHeartbeatStep(t *testing.T) {
	conn := newConn(connConfig{rwc: &mockReadWriteCloser{}, bw: internalbufio.NewWriter(io.Discard), br: internalbufio.NewReader(bytes.NewReader(nil))})
	defer conn.DisableHeartbeat()
	conn.SetHeartbeat(30*time.Second, 10*time.Second)

	s := int64(time.Second)
	t0 := conn.lastPongTime.Load() + s
	step := func(at int64) time.Duration {
		t.Helper()
		next, err := conn.heartbeatStep(at)
		if err != nil {
			t.Fatalf("step at +%ds: %v", (at-t0)/s, err)
		}
		return next
	}

	if got := step(t0); got != 10*time.Second {
		t.Fatalf("first step = %s, want 10s until the pong check", got)
	}
	if got := step(t0 + 4*s); got != 6*time.Second {
		t.Fatalf("unanswered ping at +4s = %s, want 6s left", got)
	}
	conn.lastPongTime.Store(t0 + 5*s)
	if got := step(t0 + 10*s); got != 20*time.Second {
		t.Fatalf("answered ping at +10s = %s, want 20s until next ping", got)
	}
	// The pong is now 25s old, longer than timeout, but no ping is
	// outstanding, so an idle healthy peer must not be failed.
	if got := step(t0 + 30*s); got != 10*time.Second {
		t.Fatalf("second ping at +30s = %s, want 10s", got)
	}
	if _, err := conn.heartbeatStep(t0 + 40*s); err == nil {
		t.Fatal("ping unanswered for the full timeout did not fail")
	}
}

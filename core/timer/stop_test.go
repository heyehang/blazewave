package timer_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2/core/timer"
)

func TestTimerStopEndsGoroutine(t *testing.T) {
	before := runtime.NumGoroutine()
	tm := timer.NewTimer(8)
	fired := make(chan struct{}, 1)
	tm.Add(time.Hour, func() { fired <- struct{}{} })
	tm.Stop()
	tm.Stop()
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("goroutines after Stop = %d, want <= %d", got, before)
	}
	if td := tm.Add(time.Millisecond, func() { fired <- struct{}{} }); td != nil {
		t.Fatal("Add after Stop returned an entry")
	}
	tm.Set(nil, time.Millisecond)
	select {
	case <-fired:
		t.Fatal("callback ran after Stop")
	case <-time.After(20 * time.Millisecond):
	}
}

func TestTimerStopZeroValue(t *testing.T) {
	var tm timer.Timer
	tm.Stop()
	if td := tm.Add(time.Millisecond, func() {}); td != nil {
		t.Fatal("Add on a stopped zero Timer returned an entry")
	}
}

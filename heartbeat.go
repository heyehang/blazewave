//go:build !js

package blazewave

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/heyehang/blazewave/v2/core/timer"
)

// initHeartbeat initializes the heartbeat mechanism.
func (c *Conn) initHeartbeat() {
	if c.heartbeatConfig.interval <= 0 {
		return
	}
	c.lastPongTime.Store(time.Now().UnixNano())
	c.heartbeatMu.Lock()
	c.armHeartbeatLocked()
	c.heartbeatMu.Unlock()
}

// EnableHeartbeat enables heartbeat with default settings (30s interval, 10s timeout).
func (c *Conn) EnableHeartbeat() {
	c.SetHeartbeat(30*time.Second, 10*time.Second)
}

// DisableHeartbeat disables heartbeat detection.
func (c *Conn) DisableHeartbeat() {
	c.SetHeartbeat(0, 0)
}

// SetHeartbeat configures heartbeat detection for the connection.
func (c *Conn) SetHeartbeat(interval, timeout time.Duration) {
	c.heartbeatMu.Lock()
	defer c.heartbeatMu.Unlock()

	c.heartbeatConfig.interval = interval
	c.heartbeatConfig.timeout = timeout
	if interval <= 0 {
		c.disarmHeartbeatLocked()
		return
	}
	if c.lastPongTime.Load() == 0 {
		c.lastPongTime.Store(time.Now().UnixNano())
	}
	c.armHeartbeatLocked()
}

// IsHeartbeatEnabled returns whether heartbeat is enabled.
func (c *Conn) IsHeartbeatEnabled() bool {
	c.heartbeatMu.Lock()
	defer c.heartbeatMu.Unlock()
	return c.heartbeatTimerData != nil
}

// GetHeartbeatStatus returns heartbeat status information.
func (c *Conn) GetHeartbeatStatus() (enabled bool, interval, timeout time.Duration, lastPong time.Time, failed bool) {
	c.heartbeatMu.Lock()
	enabled = c.heartbeatTimerData != nil
	interval = c.heartbeatConfig.interval
	timeout = c.heartbeatConfig.timeout
	c.heartbeatMu.Unlock()
	lastPong = time.Unix(0, c.lastPongTime.Load())
	failed = c.heartbeatFailed.Load()
	return
}

// IsHeartbeatTimerOwned returns whether the heartbeat timer is owned by this connection.
func (c *Conn) IsHeartbeatTimerOwned() bool {
	c.heartbeatMu.Lock()
	defer c.heartbeatMu.Unlock()
	return c.heartbeatTimerOwned
}

// updateLastPongTime updates the last pong timestamp (called when pong or data is received).
func (c *Conn) updateLastPongTime() {
	c.lastPongTime.Store(time.Now().UnixNano())
}

func (c *Conn) armHeartbeatLocked() {
	if c.heartbeatTimer == nil {
		c.heartbeatTimer = timer.NewTimer(1)
		c.heartbeatTimerOwned = true
	}
	c.disarmHeartbeatLocked()
	c.heartbeatPingAt, c.heartbeatPending = 0, false
	c.heartbeatTimerData = c.heartbeatTimer.Add(c.heartbeatConfig.interval, c.onHeartbeat)
}

func (c *Conn) disarmHeartbeatLocked() {
	if c.heartbeatTimer != nil && c.heartbeatTimerData != nil {
		c.heartbeatTimer.Del(c.heartbeatTimerData)
	}
	c.heartbeatTimerData = nil
}

func (c *Conn) stopHeartbeat() {
	c.heartbeatMu.Lock()
	timerPool := c.heartbeatTimer
	owned := c.heartbeatTimerOwned
	c.disarmHeartbeatLocked()
	c.heartbeatTimer = nil
	c.heartbeatTimerOwned = false
	c.heartbeatMu.Unlock()

	if owned && timerPool != nil {
		timerPool.Stop()
	}
}

func (c *Conn) onHeartbeat() {
	next, err := c.heartbeatStep(time.Now().UnixNano())
	if err != nil {
		c.handleHeartbeatFailure(err)
		return
	}
	c.heartbeatMu.Lock()
	if c.heartbeatTimer != nil && c.heartbeatTimerData != nil && next > 0 {
		c.heartbeatTimer.Set(c.heartbeatTimerData, next)
	}
	c.heartbeatMu.Unlock()
}

// heartbeatStep runs on a timer goroutine shared with other connections, so
// it never waits on the network. It fails the connection when nothing (pong
// or data) arrived within timeout of the last ping, sends the next ping in
// the background once interval has passed, and returns when to run again.
func (c *Conn) heartbeatStep(now int64) (time.Duration, error) {
	c.heartbeatMu.Lock()
	defer c.heartbeatMu.Unlock()
	interval, timeout := c.heartbeatConfig.interval, c.heartbeatConfig.timeout
	if c.heartbeatTimerData == nil || interval <= 0 {
		return 0, nil
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	if c.heartbeatPending {
		if c.lastPongTime.Load() < c.heartbeatPingAt {
			waited := time.Duration(now - c.heartbeatPingAt)
			if waited >= timeout {
				return 0, WrapConnectionError(fmt.Errorf("heartbeat timeout: no pong received for %v", timeout), "heartbeat")
			}
			return timeout - waited, nil
		}
		c.heartbeatPending = false
	}
	if c.heartbeatPingAt != 0 {
		if since := time.Duration(now - c.heartbeatPingAt); since < interval {
			return interval - since, nil
		}
	}
	c.heartbeatPingAt, c.heartbeatPending = now, true
	go c.sendHeartbeatPing()
	return min(interval, timeout), nil
}

func (c *Conn) sendHeartbeatPing() {
	p := strconv.FormatInt(c.pingCounter.Add(1), 10)
	if err := c.writeControl(context.Background(), opPing, []byte(p)); err != nil && !c.isClosed() {
		c.handleHeartbeatFailure(WrapConnectionError(err, "heartbeat ping failed"))
	}
}

// handleHeartbeatFailure handles heartbeat failures.
func (c *Conn) handleHeartbeatFailure(err error) {
	c.heartbeatFailed.Store(true)
	_ = c.CloseNow()
}

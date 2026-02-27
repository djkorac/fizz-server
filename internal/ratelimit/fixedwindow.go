package ratelimit

import (
	"sync"
	"time"
)

// FixedWindow is a per-connection fixed-window rate limiter for WebSocket events.
type FixedWindow struct {
	mu      sync.Mutex
	count   int
	limit   int
	window  time.Duration
	resetAt time.Time
}

// NewFixedWindow creates a limiter that allows limit events per window.
func NewFixedWindow(limit int, window time.Duration) *FixedWindow {
	return &FixedWindow{
		limit:   limit,
		window:  window,
		resetAt: time.Now().Add(window),
	}
}

// Allow returns true if the event is within the rate limit.
func (fw *FixedWindow) Allow() bool {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	now := time.Now()
	if now.After(fw.resetAt) {
		fw.count = 0
		fw.resetAt = now.Add(fw.window)
	}
	if fw.count >= fw.limit {
		return false
	}
	fw.count++
	return true
}

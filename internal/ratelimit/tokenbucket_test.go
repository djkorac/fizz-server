package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func TestClientIP_TrustedHeader(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("CF-Connecting-IP", "1.2.3.4")
	got := ClientIP(req, "CF-Connecting-IP")
	if got != "1.2.3.4" {
		t.Errorf("ClientIP() = %q, want %q", got, "1.2.3.4")
	}
}

func TestClientIP_FallbackToRemoteAddr(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.5:12345"
	got := ClientIP(req, "")
	if got != "203.0.113.5" {
		t.Errorf("ClientIP() = %q, want %q", got, "203.0.113.5")
	}
}

func TestEvictOldest(t *testing.T) {
	now := time.Now()
	s := &shard{
		visitors: map[string]*entry{
			"1.1.1.1": {lastSeen: now.Add(-3 * time.Second)},
			"2.2.2.2": {lastSeen: now.Add(-1 * time.Second)},
			"3.3.3.3": {lastSeen: now.Add(-5 * time.Second)}, // oldest
			"4.4.4.4": {lastSeen: now.Add(-2 * time.Second)},
		},
	}
	evictOldest(s)
	if _, ok := s.visitors["3.3.3.3"]; ok {
		t.Error("evictOldest did not remove the oldest entry")
	}
	if len(s.visitors) != 3 {
		t.Errorf("expected 3 entries after eviction, got %d", len(s.visitors))
	}
}

func TestClientIP_HeaderMissing_FallbackToRemoteAddr(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.7:9999"
	got := ClientIP(req, "CF-Connecting-IP")
	if got != "203.0.113.7" {
		t.Errorf("ClientIP() = %q, want %q", got, "203.0.113.7")
	}
}

func TestTokenBucket_Allow(t *testing.T) {
	// burst=2, rate=0: two tokens available, never refilled.
	tb := NewTokenBucket(rate.Limit(0), 2, "")
	defer tb.Stop()

	if !tb.Allow("1.2.3.4") {
		t.Error("first Allow() = false, want true")
	}
	if !tb.Allow("1.2.3.4") {
		t.Error("second Allow() = false, want true")
	}
	if tb.Allow("1.2.3.4") {
		t.Error("third Allow() = true, want false (burst exhausted)")
	}

	// A different IP has its own independent bucket.
	if !tb.Allow("5.6.7.8") {
		t.Error("Allow() for different IP = false, want true")
	}
}

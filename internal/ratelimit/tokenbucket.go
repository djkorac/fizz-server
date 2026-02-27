package ratelimit

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"fizz-server/internal/hash"
	"fizz-server/internal/httputil"

	"golang.org/x/time/rate"
)

const (
	// shardCount mirrors hub.numShards; see that constant for rationale.
	shardCount = 64

	// maxPerShard is a memory safety net against flash-crowd or DDoS scenarios
	// where new unique IPs arrive faster than the periodic cleanup (every 5 min)
	// can sweep. When hit, the oldest entry is evicted (LRU-style) so active
	// attackers stay rate-limited while stale entries are reclaimed.
	// 64 shards × 4096 = 262k IPs max.
	maxPerShard = 4096
)

type entry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type shard struct {
	mu       sync.Mutex
	visitors map[string]*entry
}

// TokenBucket is a per-IP HTTP rate limiter backed by x/time/rate.
// It uses a sharded map so that cleanup doesn't block all request handling.
type TokenBucket struct {
	shards          [shardCount]shard
	r               rate.Limit
	burst           int
	done            chan struct{}
	stopOnce        sync.Once
	trustedIPHeader string
}

// NewTokenBucket creates a per-IP rate limiter.
// r is the refill rate (events per second), burst is the max burst size.
// trustedIPHeader is the HTTP header name for the real client IP (e.g. "CF-Connecting-IP");
// pass an empty string to use RemoteAddr directly.
// It starts a background goroutine to evict stale entries.
func NewTokenBucket(r rate.Limit, burst int, trustedIPHeader string) *TokenBucket {
	tb := &TokenBucket{
		r:               r,
		burst:           burst,
		done:            make(chan struct{}),
		trustedIPHeader: trustedIPHeader,
	}
	for i := range tb.shards {
		tb.shards[i].visitors = make(map[string]*entry)
	}
	go tb.cleanup()
	return tb
}

// Stop terminates the background cleanup goroutine. Safe to call more than once.
func (tb *TokenBucket) Stop() {
	tb.stopOnce.Do(func() { close(tb.done) })
}

// Middleware returns an http.Handler middleware that enforces the rate limit.
func (tb *TokenBucket) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := ClientIP(r, tb.trustedIPHeader)
		limiter := tb.getLimiter(ip)
		if !limiter.Allow() {
			httputil.WriteJSONError(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Allow reports whether ip is within the rate limit. Use this in non-HTTP
// contexts (e.g. WebSocket goroutines) where Middleware is not applicable.
func (tb *TokenBucket) Allow(ip string) bool {
	return tb.getLimiter(ip).Allow()
}

// ClientIP extracts the client IP from r, preferring trustedIPHeader when set.
// If trustedIPHeader is empty or the header is absent, RemoteAddr is used.
// trustedIPHeader must be a single-value header set by a trusted edge proxy
// (e.g. CF-Connecting-IP, Fly-Client-IP). Multi-value headers like
// X-Forwarded-For are not safe here because the leftmost entry is
// client-controlled and trivially spoofable.
func ClientIP(r *http.Request, trustedIPHeader string) string {
	if trustedIPHeader != "" {
		if ip := strings.TrimSpace(r.Header.Get(trustedIPHeader)); ip != "" {
			return ip
		}
	}

	ip, _, _ := net.SplitHostPort(r.RemoteAddr)
	if ip == "" {
		return r.RemoteAddr
	}
	return ip
}

func (tb *TokenBucket) getShard(ip string) *shard {
	return &tb.shards[hash.FNV32a(ip)%shardCount]
}

func (tb *TokenBucket) getLimiter(ip string) *rate.Limiter {
	s := tb.getShard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.visitors[ip]
	if !ok {
		// Evict oldest entry if shard is at capacity.
		if len(s.visitors) >= maxPerShard {
			evictOldest(s)
		}
		l := rate.NewLimiter(tb.r, tb.burst)
		s.visitors[ip] = &entry{limiter: l, lastSeen: time.Now()}
		return l
	}
	e.lastSeen = time.Now()
	return e.limiter
}

// evictOldest removes the least-recently-seen entry from the shard.
// This is O(n) in shard size but preserves rate-limit state for active
// IPs, avoiding an unintended burst allowance reset. Called with s.mu held.
func evictOldest(s *shard) {
	var oldest string
	var oldestTime time.Time
	for ip, e := range s.visitors {
		if oldest == "" || e.lastSeen.Before(oldestTime) {
			oldest = ip
			oldestTime = e.lastSeen
		}
	}
	delete(s.visitors, oldest)
}

func (tb *TokenBucket) cleanup() {
	// Sweep every 5 min; evict entries idle for 10 min. The 2× ratio ensures
	// an entry survives at least one full sweep cycle after going idle,
	// preventing premature eviction of IPs slightly slower than the sweep.
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-tb.done:
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-10 * time.Minute)
			for i := range tb.shards {
				tb.cleanShard(&tb.shards[i], cutoff)
			}
		}
	}
}

func (tb *TokenBucket) cleanShard(s *shard, cutoff time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ip, e := range s.visitors {
		if e.lastSeen.Before(cutoff) {
			delete(s.visitors, ip)
		}
	}
}

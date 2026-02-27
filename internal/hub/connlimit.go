package hub

import (
	"sync"

	"fizz-server/internal/hash"
)

// connLimitShards mirrors hub.numShards; see that constant for rationale.
const connLimitShards = 64

type connShard struct {
	mu    sync.Mutex
	conns map[string]int
}

// IPConnLimit tracks concurrent WebSocket connections per IP and enforces
// a configurable maximum. It uses a sharded map to reduce lock contention.
type IPConnLimit struct {
	shards [connLimitShards]connShard
	max    int
}

// NewIPConnLimit creates a limiter that allows at most max concurrent
// connections from a single IP address.
func NewIPConnLimit(max int) *IPConnLimit {
	l := &IPConnLimit{max: max}
	for i := range l.shards {
		l.shards[i].conns = make(map[string]int)
	}
	return l
}

func (l *IPConnLimit) getShard(ip string) *connShard {
	return &l.shards[hash.FNV32a(ip)%connLimitShards]
}

// AllowIP increments the connection count for ip and returns true if
// the count is within the limit. If the limit would be exceeded it
// returns false without incrementing.
func (l *IPConnLimit) AllowIP(ip string) bool {
	s := l.getShard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns[ip] >= l.max {
		return false
	}
	s.conns[ip]++
	return true
}

// ReleaseIP decrements the connection count for ip. Call this when a
// WebSocket connection closes.
func (l *IPConnLimit) ReleaseIP(ip string) {
	s := l.getShard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := s.conns[ip]; n > 1 {
		s.conns[ip] = n - 1
	} else {
		delete(s.conns, ip)
	}
}

// Count returns the current connection count for ip (used in tests).
func (l *IPConnLimit) Count(ip string) int {
	s := l.getShard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns[ip]
}

type userConnShard struct {
	mu    sync.Mutex
	conns map[string]*Conn
}

// UserConnLimit enforces at most one active WebSocket connection per user.
// When a second connection claims a slot the previous Conn is returned to
// the caller, which is responsible for closing it.
type UserConnLimit struct {
	shards [connLimitShards]userConnShard
}

// NewUserConnLimit creates a UserConnLimit.
func NewUserConnLimit() *UserConnLimit {
	l := &UserConnLimit{}
	for i := range l.shards {
		l.shards[i].conns = make(map[string]*Conn)
	}
	return l
}

func (l *UserConnLimit) getUserShard(userHash string) *userConnShard {
	return &l.shards[hash.FNV32a(userHash)%connLimitShards]
}

// Claim records newConn as the sole active connection for userHash and
// returns the previous connection (if any). The caller must close it.
func (l *UserConnLimit) Claim(userHash string, newConn *Conn) *Conn {
	s := l.getUserShard(userHash)
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.conns[userHash]
	s.conns[userHash] = newConn
	return old
}

// Release removes userHash from the limit only if the current entry still
// points to conn. This is a no-op when a newer connection has already
// claimed the slot, preventing a reconnect race from clearing the new entry.
func (l *UserConnLimit) Release(userHash string, conn *Conn) {
	s := l.getUserShard(userHash)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns[userHash] == conn {
		delete(s.conns, userHash)
	}
}

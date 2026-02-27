package hub

import (
	"fmt"
	"sync"
	"testing"
)

func TestIPConnLimit_Basic(t *testing.T) {
	l := NewIPConnLimit(3)

	for i := range 3 {
		if !l.AllowIP("1.2.3.4") {
			t.Fatalf("AllowIP should succeed on attempt %d", i+1)
		}
	}
	if l.AllowIP("1.2.3.4") {
		t.Fatal("AllowIP should fail after reaching limit")
	}
	if l.Count("1.2.3.4") != 3 {
		t.Fatalf("expected count 3, got %d", l.Count("1.2.3.4"))
	}
}

func TestIPConnLimit_Release(t *testing.T) {
	l := NewIPConnLimit(2)

	l.AllowIP("10.0.0.1")
	l.AllowIP("10.0.0.1")

	if l.AllowIP("10.0.0.1") {
		t.Fatal("should be at limit")
	}

	l.ReleaseIP("10.0.0.1")
	if l.Count("10.0.0.1") != 1 {
		t.Fatalf("expected count 1 after release, got %d", l.Count("10.0.0.1"))
	}

	if !l.AllowIP("10.0.0.1") {
		t.Fatal("AllowIP should succeed after release")
	}
}

func TestIPConnLimit_ReleaseToZero(t *testing.T) {
	l := NewIPConnLimit(5)
	l.AllowIP("10.0.0.2")
	l.ReleaseIP("10.0.0.2")

	if l.Count("10.0.0.2") != 0 {
		t.Fatalf("expected count 0, got %d", l.Count("10.0.0.2"))
	}
}

func TestIPConnLimit_IndependentIPs(t *testing.T) {
	l := NewIPConnLimit(1)
	if !l.AllowIP("a") {
		t.Fatal("first IP should be allowed")
	}
	if !l.AllowIP("b") {
		t.Fatal("second IP should be allowed independently")
	}
	if l.AllowIP("a") {
		t.Fatal("first IP should be at limit")
	}
}

func TestIPConnLimit_Concurrent(t *testing.T) {
	const max = 5
	l := NewIPConnLimit(max)
	ip := "192.168.1.1"

	var wg sync.WaitGroup
	allowed := make(chan struct{}, 100)

	for range 20 {
		wg.Go(func() {
			if l.AllowIP(ip) {
				allowed <- struct{}{}
			}
		})
	}
	wg.Wait()
	close(allowed)

	got := len(allowed)
	if got != max {
		t.Fatalf("expected exactly %d allowed, got %d", max, got)
	}
}

func TestIPConnLimit_ReleaseUnknownIP(t *testing.T) {
	l := NewIPConnLimit(5)
	// Should not panic on unknown IP.
	l.ReleaseIP("unknown")
	if l.Count("unknown") != 0 {
		t.Fatal("unknown IP should have count 0")
	}
}

func TestIPConnLimit_ManyIPs(t *testing.T) {
	l := NewIPConnLimit(2)
	for i := range 1000 {
		ip := fmt.Sprintf("10.%d.%d.%d", i/65536, (i/256)%256, i%256)
		if !l.AllowIP(ip) {
			t.Fatalf("first connection from %s should be allowed", ip)
		}
	}
}

// --- UserConnLimit ---

func TestUserConnLimit_ClaimNoPrior(t *testing.T) {
	l := NewUserConnLimit()
	if old := l.Claim("u1", &Conn{}); old != nil {
		t.Fatalf("first claim should return nil, got %v", old)
	}
}

func TestUserConnLimit_ClaimDisplaces(t *testing.T) {
	l := NewUserConnLimit()
	c1 := &Conn{}
	c2 := &Conn{}
	l.Claim("u1", c1)
	if old := l.Claim("u1", c2); old != c1 {
		t.Fatalf("second claim should return first conn, got %v", old)
	}
}

func TestUserConnLimit_ReleaseMatchingConn(t *testing.T) {
	l := NewUserConnLimit()
	c := &Conn{}
	l.Claim("u1", c)
	l.Release("u1", c)
	// After release, a new claim should see an empty slot.
	if old := l.Claim("u1", &Conn{}); old != nil {
		t.Fatalf("after release, claim should return nil, got %v", old)
	}
}

func TestUserConnLimit_ReleaseNonMatchingConn(t *testing.T) {
	l := NewUserConnLimit()
	c1 := &Conn{}
	c2 := &Conn{}
	l.Claim("u1", c1)
	l.Claim("u1", c2) // c2 is now current
	// Releasing the stale c1 must not evict c2's slot.
	l.Release("u1", c1)
	c3 := &Conn{}
	if old := l.Claim("u1", c3); old != c2 {
		t.Fatalf("stale release should not clear slot: got %v, want %v", old, c2)
	}
}

func TestUserConnLimit_ReleaseUnknownUser(t *testing.T) {
	l := NewUserConnLimit()
	// Must not panic.
	l.Release("unknown", &Conn{})
}

func TestUserConnLimit_IndependentUsers(t *testing.T) {
	l := NewUserConnLimit()
	c1 := &Conn{}
	c2 := &Conn{}
	l.Claim("u1", c1)
	if old := l.Claim("u2", c2); old != nil {
		t.Fatalf("different users should not displace each other, got %v", old)
	}
}

func TestUserConnLimit_Concurrent(t *testing.T) {
	l := NewUserConnLimit()
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			c := &Conn{}
			l.Claim("u1", c)
			l.Release("u1", c)
		})
	}
	wg.Wait()
	// After all goroutines, slot should be empty.
	if old := l.Claim("u1", &Conn{}); old != nil {
		t.Fatalf("after concurrent claim+release, slot should be empty, got %v", old)
	}
}

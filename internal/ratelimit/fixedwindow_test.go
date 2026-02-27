package ratelimit

import (
	"testing"
	"time"
)

func TestFixedWindow_AllowsUpToLimit(t *testing.T) {
	fw := NewFixedWindow(5, time.Second)
	for i := range 5 {
		if !fw.Allow() {
			t.Fatalf("Allow() = false on event %d, want true", i+1)
		}
	}
}

func TestFixedWindow_RejectsAtLimit(t *testing.T) {
	fw := NewFixedWindow(3, time.Second)
	for range 3 {
		fw.Allow()
	}
	if fw.Allow() {
		t.Error("Allow() = true after limit exceeded, want false")
	}
}

func TestFixedWindow_ResetsAfterWindow(t *testing.T) {
	fw := NewFixedWindow(2, 50*time.Millisecond)
	fw.Allow()
	fw.Allow()
	if fw.Allow() {
		t.Fatal("Allow() = true after limit, want false")
	}
	time.Sleep(60 * time.Millisecond)
	if !fw.Allow() {
		t.Error("Allow() = false after window reset, want true")
	}
}

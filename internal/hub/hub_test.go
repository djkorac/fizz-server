package hub

import (
	"log/slog"
	"sync"
	"testing"
)

var discardLogger = slog.New(slog.DiscardHandler)

func newConn(groupID, userHash string, sendBuf int) *Conn {
	return &Conn{
		GroupID:  groupID,
		UserHash: userHash,
		Send:     make(chan Frame, sendBuf),
	}
}

// --- Register ---

func TestHub_Register_IncrementsCount(t *testing.T) {
	h := New(discardLogger)
	h.Register(newConn("g1", "user0001", 1))
	if got := h.ConnectedCount(); got != 1 {
		t.Fatalf("expected ConnectedCount=1, got %d", got)
	}
}

func TestHub_Register_MultipleConnsInGroup(t *testing.T) {
	h := New(discardLogger)
	h.Register(newConn("g1", "user0001", 1))
	h.Register(newConn("g1", "user0002", 1))
	if got := h.ConnectedCount(); got != 2 {
		t.Fatalf("expected ConnectedCount=2, got %d", got)
	}
}

func TestHub_Register_MultipleGroups(t *testing.T) {
	h := New(discardLogger)
	h.Register(newConn("g1", "user0001", 1))
	h.Register(newConn("g2", "user0002", 1))
	if got := h.ConnectedCount(); got != 2 {
		t.Fatalf("expected ConnectedCount=2, got %d", got)
	}
}

func TestHub_Register_ReturnsTrueWhenNotDraining(t *testing.T) {
	h := New(discardLogger)
	if !h.Register(newConn("g1", "user0001", 1)) {
		t.Fatal("expected Register to return true on a fresh hub")
	}
}

func TestHub_Register_ReturnsFalseWhenDraining(t *testing.T) {
	h := New(discardLogger)
	h.CloseAll() // sets draining = true
	c := newConn("g1", "user0001", 1)
	if h.Register(c) {
		t.Fatal("expected Register to return false when hub is draining")
	}
	if got := h.ConnectedCount(); got != 0 {
		t.Fatalf("expected ConnectedCount=0, got %d", got)
	}
}

// --- Unregister ---

func TestHub_Unregister_DecrementsCount(t *testing.T) {
	h := New(discardLogger)
	c := newConn("g1", "user0001", 1)
	h.Register(c)
	h.Unregister(c)
	if got := h.ConnectedCount(); got != 0 {
		t.Fatalf("expected ConnectedCount=0, got %d", got)
	}
}

func TestHub_Unregister_ClosesSendChannel(t *testing.T) {
	h := New(discardLogger)
	c := newConn("g1", "user0001", 1)
	h.Register(c)
	h.Unregister(c)
	_, ok := <-c.Send
	if ok {
		t.Fatal("expected Send channel to be closed after Unregister")
	}
}

func TestHub_Unregister_CleansUpEmptyGroup(t *testing.T) {
	h := New(discardLogger)
	c := newConn("g1", "user0001", 1)
	h.Register(c)
	h.Unregister(c)

	// A fresh conn for the same group should register cleanly.
	h.Register(newConn("g1", "user0002", 1))
	if got := h.ConnectedCount(); got != 1 {
		t.Fatalf("expected ConnectedCount=1 after re-register, got %d", got)
	}
}

func TestHub_Unregister_LeavesOtherConnsInGroup(t *testing.T) {
	h := New(discardLogger)
	c1 := newConn("g1", "user0001", 1)
	c2 := newConn("g1", "user0002", 1)
	h.Register(c1)
	h.Register(c2)
	h.Unregister(c1)

	if got := h.ConnectedCount(); got != 1 {
		t.Fatalf("expected ConnectedCount=1, got %d", got)
	}
	// c2 should still receive broadcasts.
	msg := Frame{Data: [4]byte{1, 2, 3, 4}}
	h.Broadcast("g1", msg, "sender01")
	if f := <-c2.Send; f != msg {
		t.Fatalf("c2 got %v, want %v", f, msg)
	}
}

func TestHub_Unregister_Idempotent(t *testing.T) {
	h := New(discardLogger)
	c := newConn("g1", "user0001", 1)
	h.Register(c)
	h.Unregister(c)
	// Second call must not panic or double-decrement.
	h.Unregister(c)
	if got := h.ConnectedCount(); got != 0 {
		t.Fatalf("expected ConnectedCount=0, got %d", got)
	}
}

func TestHub_Unregister_UnknownConn(t *testing.T) {
	h := New(discardLogger)
	// Unregistering a conn that was never registered must not panic.
	h.Unregister(newConn("g1", "user0001", 1))
	if got := h.ConnectedCount(); got != 0 {
		t.Fatalf("expected ConnectedCount=0, got %d", got)
	}
}

// --- Broadcast ---

func TestHub_Broadcast_DeliversToReceivers(t *testing.T) {
	h := New(discardLogger)
	recv1 := newConn("g1", "recv0001", 1)
	recv2 := newConn("g1", "recv0002", 1)
	h.Register(newConn("g1", "sender01", 1))
	h.Register(recv1)
	h.Register(recv2)

	msg := Frame{Data: [4]byte{1, 2, 3, 4}}
	h.Broadcast("g1", msg, "sender01")

	if f := <-recv1.Send; f != msg {
		t.Fatalf("recv1 got %v, want %v", f, msg)
	}
	if f := <-recv2.Send; f != msg {
		t.Fatalf("recv2 got %v, want %v", f, msg)
	}
}

func TestHub_Broadcast_ExcludesSender(t *testing.T) {
	h := New(discardLogger)
	sender := newConn("g1", "sender01", 1)
	h.Register(sender)

	h.Broadcast("g1", Frame{Data: [4]byte{1, 2, 3, 4}}, "sender01")

	select {
	case <-sender.Send:
		t.Fatal("sender should not receive its own broadcast")
	default:
	}
}

func TestHub_Broadcast_IncrementsBroadcastCount(t *testing.T) {
	h := New(discardLogger)
	h.Register(newConn("g1", "recv0001", 4))

	msg := Frame{Data: [4]byte{1, 0, 0, 0}}
	h.Broadcast("g1", msg, "sender01")
	h.Broadcast("g1", msg, "sender01")

	if got := h.BroadcastCount(); got != 2 {
		t.Fatalf("expected BroadcastCount=2, got %d", got)
	}
}

func TestHub_Broadcast_DropsWhenChannelFull(t *testing.T) {
	h := New(discardLogger)
	// Unbuffered channel: every non-blocking send will be dropped.
	h.Register(newConn("g1", "receiver", 0))

	h.Broadcast("g1", Frame{Data: [4]byte{1, 0, 0, 0}}, "sender01")

	if got := h.DroppedMsgs(); got != 1 {
		t.Fatalf("expected DroppedMsgs=1, got %d", got)
	}
	if got := h.BroadcastCount(); got != 0 {
		t.Fatalf("expected BroadcastCount=0 on drop, got %d", got)
	}
}

func TestHub_Broadcast_NoopForMissingGroup(t *testing.T) {
	h := New(discardLogger)
	// Must not panic.
	h.Broadcast("nonexistent", Frame{Data: [4]byte{1, 0, 0, 0}}, "sender01")
	if got := h.BroadcastCount(); got != 0 {
		t.Fatalf("expected BroadcastCount=0, got %d", got)
	}
}

func TestHub_Broadcast_IsolatesGroups(t *testing.T) {
	h := New(discardLogger)
	cA := newConn("groupA", "user000a", 1)
	cB := newConn("groupB", "user000b", 1)
	h.Register(cA)
	h.Register(cB)

	h.Broadcast("groupA", Frame{Data: [4]byte{9, 9, 9, 9}}, "sender01")

	select {
	case <-cB.Send:
		t.Fatal("conn in groupB should not receive a groupA broadcast")
	default:
	}
}

// --- Concurrent safety (run with -race) ---

func TestHub_ConcurrentRegisterUnregister(t *testing.T) {
	h := New(discardLogger)
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			c := newConn("g1", "user0001", 1)
			h.Register(c)
			h.Unregister(c)
		})
	}
	wg.Wait()
	if got := h.ConnectedCount(); got != 0 {
		t.Fatalf("expected ConnectedCount=0, got %d", got)
	}
}

func TestHub_ConcurrentBroadcast(t *testing.T) {
	h := New(discardLogger)
	for range 10 {
		h.Register(newConn("g1", "recv0001", 32))
	}

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			h.Broadcast("g1", Frame{Data: [4]byte{1, 0, 0, 0}}, "sender01")
		})
	}
	wg.Wait()
}

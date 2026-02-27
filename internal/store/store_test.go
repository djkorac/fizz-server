package store

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func newTestStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	opts := badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return New(db, cfg, slog.New(slog.DiscardHandler))
}

func TestUserTTLExpiry(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  2 * time.Second,
		GroupTTL: time.Hour,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Should be readable immediately.
	if _, err := s.GetUser(ctx, "testhash1"); err != nil {
		t.Fatalf("GetUser before expiry: %v", err)
	}

	// Wait for TTL to expire.
	time.Sleep(3 * time.Second)

	_, err := s.GetUser(ctx, "testhash1")
	if !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("expected ErrUserNotFound after TTL, got %v", err)
	}
}

func TestGroupTTLExpiry(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  time.Hour,
		GroupTTL: 2 * time.Second,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	// Group should be readable immediately.
	err = s.db.View(func(txn *badger.Txn) error {
		_, err := getGroup(txn, groupID)
		return err
	})
	if err != nil {
		t.Fatalf("getGroup before expiry: %v", err)
	}

	// Wait for TTL to expire.
	time.Sleep(3 * time.Second)

	err = s.db.View(func(txn *badger.Txn) error {
		_, err := getGroup(txn, groupID)
		return err
	})
	if !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("expected ErrGroupNotFound after TTL, got %v", err)
	}
}

func TestTTLRefreshOnWrite(t *testing.T) {
	t.Parallel()
	// BadgerDB truncates TTL to second granularity (via time.Unix()), so the
	// effective TTL can be up to 1s shorter than the nominal value. We use a
	// 4s TTL and generous margins to avoid flakiness.
	s := newTestStore(t, Config{
		UserTTL:  4 * time.Second,
		GroupTTL: time.Hour,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Touch at 2s (well within effective TTL of 3-4s).
	time.Sleep(2 * time.Second)
	if err := s.TouchUser(ctx, "testhash1"); err != nil {
		t.Fatalf("TouchUser: %v", err)
	}

	// Read at ~4.5s from creation — past the original TTL (max 4s) but
	// within the refreshed TTL (touch at 2s + 4s nominal = 6s).
	time.Sleep(2500 * time.Millisecond)

	if _, err := s.GetUser(ctx, "testhash1"); err != nil {
		t.Fatalf("expected user to survive past original TTL after refresh, got %v", err)
	}
}

func TestOrphanedGroupIDAfterTTL(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  time.Hour,
		GroupTTL: 2 * time.Second,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	_, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	// Verify user has a group.
	u, err := s.GetUser(ctx, "testhash1")
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if u.GroupID == "" {
		t.Fatal("expected user to have a group")
	}

	// Wait for group TTL to expire.
	time.Sleep(3 * time.Second)

	// Creating a new group should gracefully handle the orphaned reference.
	newID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup after orphan: %v", err)
	}

	u, err = s.GetUser(ctx, "testhash1")
	if err != nil {
		t.Fatalf("GetUser after new group: %v", err)
	}
	if u.GroupID != newID {
		t.Fatalf("expected GroupID %q, got %q", newID, u.GroupID)
	}
}

func TestTouchUser(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  2 * time.Second,
		GroupTTL: time.Hour,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Touch midway through TTL.
	time.Sleep(1 * time.Second)
	if err := s.TouchUser(ctx, "testhash1"); err != nil {
		t.Fatalf("TouchUser: %v", err)
	}

	// Verify user data is preserved.
	u, err := s.GetUser(ctx, "testhash1")
	if err != nil {
		t.Fatalf("GetUser after touch: %v", err)
	}
	if u.CreatedAt == 0 {
		t.Fatal("expected CreatedAt to be preserved")
	}

	// Touch on nonexistent user should return error.
	err = s.TouchUser(ctx, "nonexistent")
	if !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("expected ErrUserNotFound for nonexistent user, got %v", err)
	}
}

func TestTouchGroup(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  time.Hour,
		GroupTTL: 4 * time.Second,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	// Touch midway through TTL.
	time.Sleep(2 * time.Second)
	if err := s.TouchGroup(ctx, groupID); err != nil {
		t.Fatalf("TouchGroup: %v", err)
	}

	// At ~4.5s from creation — past the original TTL but within the refreshed TTL.
	time.Sleep(2500 * time.Millisecond)

	err = s.db.View(func(txn *badger.Txn) error {
		g, err := getGroup(txn, groupID)
		if err != nil {
			return err
		}
		if len(g.Members) != 1 {
			t.Fatalf("expected 1 member, got %d", len(g.Members))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected group to survive past original TTL after refresh, got %v", err)
	}

	// Touch on nonexistent group should return error.
	err = s.TouchGroup(ctx, "nonexistent")
	if !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("expected ErrGroupNotFound for nonexistent group, got %v", err)
	}
}

func TestTouchThrottling(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:       time.Hour,
		GroupTTL:      time.Hour,
		TouchInterval: time.Hour, // effectively infinite for this test
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	// First touch should write (not throttled).
	if err := s.TouchUser(ctx, "testhash1"); err != nil {
		t.Fatalf("first TouchUser: %v", err)
	}
	if err := s.TouchGroup(ctx, groupID); err != nil {
		t.Fatalf("first TouchGroup: %v", err)
	}

	// Immediate second touch should be a no-op (throttled) — verify by
	// checking that a nonexistent key is also silently skipped when an
	// entry is planted in the lastTouched map.
	s.lastTouched.Store("u:gone", time.Now())
	if err := s.TouchUser(ctx, "gone"); err != nil {
		t.Fatalf("expected throttled TouchUser to return nil, got %v", err)
	}

	s.lastTouched.Store("g:gone", time.Now())
	if err := s.TouchGroup(ctx, "gone"); err != nil {
		t.Fatalf("expected throttled TouchGroup to return nil, got %v", err)
	}
}

func TestTouchThrottling_ZeroInterval(t *testing.T) {
	t.Parallel()
	// TouchInterval zero → no throttling, every call writes.
	s := newTestStore(t, Config{
		UserTTL:  time.Hour,
		GroupTTL: time.Hour,
	})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Both calls should actually hit the DB (no throttling).
	if err := s.TouchUser(ctx, "testhash1"); err != nil {
		t.Fatalf("first TouchUser: %v", err)
	}
	if err := s.TouchUser(ctx, "testhash1"); err != nil {
		t.Fatalf("second TouchUser: %v", err)
	}

	// Nonexistent key should still return an error (not silently skipped).
	if err := s.TouchUser(ctx, "nonexistent"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("expected ErrUserNotFound, got %v", err)
	}
}

func TestStartTouchSweep(t *testing.T) {
	t.Parallel()
	const interval = 100 * time.Millisecond
	s := newTestStore(t, Config{
		UserTTL:       time.Hour,
		GroupTTL:      time.Hour,
		TouchInterval: interval,
	})

	// Plant a stale entry well beyond the interval.
	s.lastTouched.Store("u:stale", time.Now().Add(-time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.StartTouchSweep(ctx)

	// Wait for one sweep tick.
	time.Sleep(interval + 50*time.Millisecond)

	if _, ok := s.lastTouched.Load("u:stale"); ok {
		t.Error("expected stale entry to be swept")
	}

	// Cancel and verify no panic / clean exit.
	cancel()
	time.Sleep(50 * time.Millisecond)
}

func TestStartTouchSweep_ZeroInterval(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:  time.Hour,
		GroupTTL: time.Hour,
	})

	// Should be a no-op (no goroutine started).
	s.StartTouchSweep(t.Context())
}

func TestGetGroup_Basic(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	g, err := s.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if len(g.Members) != 1 {
		t.Errorf("len(Members) = %d, want 1", len(g.Members))
	}
}

func TestGetGroup_NotFound(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour})
	_, err := s.GetGroup(context.Background(), "does-not-exist")
	if !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("expected ErrGroupNotFound, got %v", err)
	}
}

func TestJoinGroup_Basic(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour, MaxGroupSize: 10})
	ctx := context.Background()

	for _, h := range []string{"host", "guest"} {
		if err := s.CreateUser(ctx, h); err != nil {
			t.Fatalf("CreateUser %s: %v", h, err)
		}
	}
	groupID, _, err := s.CreateGroup(ctx, "host")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	oldGroup, err := s.JoinGroup(ctx, "guest", groupID)
	if err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}
	if oldGroup != "" {
		t.Errorf("expected no old group for new user, got %q", oldGroup)
	}
	g, err := s.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if len(g.Members) != 2 {
		t.Errorf("len(Members) = %d, want 2", len(g.Members))
	}
	u, err := s.GetUser(ctx, "guest")
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if u.GroupID != groupID {
		t.Errorf("guest GroupID = %q, want %q", u.GroupID, groupID)
	}
}

func TestJoinGroup_GroupNotFound(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	_, err := s.JoinGroup(ctx, "testhash1", "does-not-exist")
	if !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("expected ErrGroupNotFound, got %v", err)
	}
}

func TestJoinGroup_GroupFull(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour, MaxGroupSize: 2})
	ctx := context.Background()

	for _, h := range []string{"hashuser1", "hashuser2", "hashuser3"} {
		if err := s.CreateUser(ctx, h); err != nil {
			t.Fatalf("CreateUser %s: %v", h, err)
		}
	}
	groupID, _, err := s.CreateGroup(ctx, "hashuser1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if _, err := s.JoinGroup(ctx, "hashuser2", groupID); err != nil {
		t.Fatalf("JoinGroup h2: %v", err)
	}
	_, err = s.JoinGroup(ctx, "hashuser3", groupID)
	if !errors.Is(err, ErrGroupFull) {
		t.Fatalf("expected ErrGroupFull, got %v", err)
	}
}

func TestJoinGroup_AlreadyInSameGroup(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour, MaxGroupSize: 10})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	// Re-joining the same group must be a no-op (no double-counting).
	if _, err := s.JoinGroup(ctx, "testhash1", groupID); err != nil {
		t.Fatalf("JoinGroup same group: %v", err)
	}
	g, err := s.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if len(g.Members) != 1 {
		t.Errorf("len(Members) after re-join = %d, want 1 (no double-count)", len(g.Members))
	}
}

func TestLeaveGroup_Basic(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour, MaxGroupSize: 10})
	ctx := context.Background()

	for _, h := range []string{"hashuser1", "hashuser2"} {
		if err := s.CreateUser(ctx, h); err != nil {
			t.Fatalf("CreateUser %s: %v", h, err)
		}
	}
	groupID, _, err := s.CreateGroup(ctx, "hashuser1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if _, err := s.JoinGroup(ctx, "hashuser2", groupID); err != nil {
		t.Fatalf("JoinGroup h2: %v", err)
	}

	leftGroupID, err := s.LeaveGroup(ctx, "hashuser1")
	if err != nil {
		t.Fatalf("LeaveGroup: %v", err)
	}
	if leftGroupID != groupID {
		t.Errorf("returned groupID = %q, want %q", leftGroupID, groupID)
	}
	u, err := s.GetUser(ctx, "hashuser1")
	if err != nil {
		t.Fatalf("GetUser h1: %v", err)
	}
	if u.GroupID != "" {
		t.Errorf("h1.GroupID = %q after leave, want empty", u.GroupID)
	}
	g, err := s.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if len(g.Members) != 1 {
		t.Errorf("len(Members) after h1 leave = %d, want 1", len(g.Members))
	}
}

func TestLeaveGroup_NotInGroup(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	_, err := s.LeaveGroup(ctx, "testhash1")
	if !errors.Is(err, ErrNotInGroup) {
		t.Fatalf("expected ErrNotInGroup, got %v", err)
	}
}

func TestLeaveGroup_LastMemberDeletesGroup(t *testing.T) {
	s := newTestStore(t, Config{UserTTL: time.Hour, GroupTTL: time.Hour})
	ctx := context.Background()

	if err := s.CreateUser(ctx, "testhash1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	groupID, _, err := s.CreateGroup(ctx, "testhash1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if _, err := s.LeaveGroup(ctx, "testhash1"); err != nil {
		t.Fatalf("LeaveGroup: %v", err)
	}
	_, err = s.GetGroup(ctx, groupID)
	if !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("expected ErrGroupNotFound after last member leaves, got %v", err)
	}
}

// TestFilterLiveMembers_UnreadableMember_TreatsAsLive verifies that a member
// whose record exists but cannot be decoded is kept in the live set rather than
// silently evicted as a phantom. This guards against a DB error during a
// capacity check incorrectly opening slots in a full group.
func TestFilterLiveMembers_UnreadableMember_TreatsAsLive(t *testing.T) {
	opts := badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	defer db.Close()

	s := New(db, Config{}, slog.New(slog.DiscardHandler))

	// Write corrupted JSON for one member. getUser will return a json.Unmarshal
	// error — neither nil nor ErrUserNotFound — triggering the error branch.
	if err := db.Update(func(txn *badger.Txn) error {
		return txn.Set(userKey("corruptd1"), []byte("not-json"))
	}); err != nil {
		t.Fatalf("write corrupt member: %v", err)
	}
	// "missing01" has no key at all → ErrUserNotFound → confirmed phantom → dropped.

	var live []string
	if err := db.View(func(txn *badger.Txn) error {
		live = s.filterLiveMembers(txn, []string{"corruptd1", "missing01"})
		return nil
	}); err != nil {
		t.Fatalf("db.View: %v", err)
	}

	if len(live) != 1 || live[0] != "corruptd1" {
		t.Errorf("filterLiveMembers = %v, want [corrupt]", live)
	}
}

// TestJoinGroup_PhantomMemberRepair verifies that a user whose TTL expires
// while in a group is treated as a phantom and does not permanently occupy a
// slot. A third user must be able to join once the phantom is evicted.
func TestJoinGroup_PhantomMemberRepair(t *testing.T) {
	t.Parallel()
	s := newTestStore(t, Config{
		UserTTL:      2 * time.Second,
		GroupTTL:     time.Hour,
		MaxGroupSize: 2,
	})
	ctx := context.Background()

	for _, h := range []string{"hashuser1", "hashuser2", "hashuser3"} {
		if err := s.CreateUser(ctx, h); err != nil {
			t.Fatalf("CreateUser %s: %v", h, err)
		}
	}

	// h1 creates the group and h2 joins, filling it to capacity.
	groupID, _, err := s.CreateGroup(ctx, "hashuser1")
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if _, err := s.JoinGroup(ctx, "hashuser2", groupID); err != nil {
		t.Fatalf("JoinGroup h2: %v", err)
	}

	// Confirm the group is full.
	if _, err := s.JoinGroup(ctx, "hashuser3", groupID); !errors.Is(err, ErrGroupFull) {
		t.Fatalf("expected ErrGroupFull before expiry, got %v", err)
	}

	// h1 and h2 stop authenticating; their user records expire.
	// h3 keeps a live user record (re-created to simulate still being active).
	time.Sleep(3 * time.Second)

	// h3's user record expired too, so recreate it (simulates h3 re-authing).
	if err := s.CreateUser(ctx, "hashuser3"); err != nil {
		t.Fatalf("CreateUser h3 refresh: %v", err)
	}

	// JoinGroup must repair the phantom members and allow h3 in.
	if _, err := s.JoinGroup(ctx, "hashuser3", groupID); err != nil {
		t.Fatalf("JoinGroup h3 after phantom expiry: %v", err)
	}

	g, err := s.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if len(g.Members) != 1 {
		t.Errorf("len(Members) = %d, want 1 (only h3)", len(g.Members))
	}
	if len(g.Members) == 1 && g.Members[0] != "hashuser3" {
		t.Errorf("Members[0] = %q, want %q", g.Members[0], "hashuser3")
	}
}

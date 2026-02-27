package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"fizz-server/internal/group"

	"github.com/dgraph-io/badger/v4"
)

var (
	ErrUserNotFound     = errors.New("user not found")
	ErrUserExists       = errors.New("user already exists")
	ErrGroupNotFound    = errors.New("group not found")
	ErrNotInGroup       = errors.New("user not in a group")
	ErrGroupFull        = errors.New("group is full")
	errGroupIDCollision = errors.New("group id collision")
)

type User struct {
	GroupID   string `json:"group_id"`
	CreatedAt int64  `json:"created_at"`
}

type Group struct {
	// Members contains HMAC-SHA256 token hashes (hex-encoded, 64 chars each),
	// the same values used as keys in user records (see userKey). These are
	// security-sensitive: if the pepper leaks, token hashes could theoretically
	// be brute-forced.
	Members   []string `json:"members"`
	CreatedAt int64    `json:"created_at"`
}

// Config holds tuning parameters for the store.
type Config struct {
	GroupTTL     time.Duration
	UserTTL      time.Duration
	MaxGroupSize int

	// TouchInterval is the minimum interval between actual TTL-refresh
	// writes for the same user or group key. Calls to TouchUser/TouchGroup
	// within this window are no-ops. Zero means every call writes (no
	// throttling).
	TouchInterval time.Duration
}

type Store struct {
	db          *badger.DB
	cfg         Config
	logger      *slog.Logger
	lastTouched sync.Map // key (string) → time.Time
}

// New creates a Store backed by the given Badger database.
func New(db *badger.DB, cfg Config, logger *slog.Logger) *Store {
	return &Store{db: db, cfg: cfg, logger: logger}
}

// StartTouchSweep runs a background goroutine that periodically removes
// stale entries from the lastTouched map. An entry is stale when it is
// older than TouchInterval, meaning the throttle window has already
// expired and the entry serves no purpose. The goroutine exits when ctx
// is cancelled.
func (s *Store) StartTouchSweep(ctx context.Context) {
	if s.cfg.TouchInterval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(s.cfg.TouchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cutoff := time.Now().Add(-s.cfg.TouchInterval)
				s.lastTouched.Range(func(key, value any) bool {
					if value.(time.Time).Before(cutoff) {
						s.lastTouched.Delete(key)
					}
					return true
				})
			}
		}
	}()
}

// touchThrottled returns true if key was touched within the configured
// TouchInterval and the write should be skipped. Otherwise it records
// the current time and returns false.
func (s *Store) touchThrottled(key string) bool {
	if s.cfg.TouchInterval <= 0 {
		return false
	}
	// Load + Store is intentionally non-atomic; the worst case is a
	// redundant TTL-refresh write, which is harmless.
	now := time.Now()
	if v, ok := s.lastTouched.Load(key); ok {
		if now.Sub(v.(time.Time)) < s.cfg.TouchInterval {
			return true
		}
	}
	s.lastTouched.Store(key, now)
	return false
}

// Note on context: Badger's db.View and db.Update closures are synchronous and
// do not accept a context, so cancellation cannot be honoured within a
// transaction. Methods that call them directly accept _ context.Context for
// API compatibility and to ease future backend migration. Methods that use
// updateWithRetry do respect context cancellation, but only between retries.
const maxConflictRetries = 5

func userKey(hash string) []byte { return []byte("u:" + hash) }
func groupKey(id string) []byte  { return []byte("g:" + id) }

// setUser marshals a User and writes it with the configured UserTTL.
func (s *Store) setUser(txn *badger.Txn, hash string, u User) error {
	val, err := json.Marshal(u)
	if err != nil {
		return err
	}
	return txn.SetEntry(badger.NewEntry(userKey(hash), val).WithTTL(s.cfg.UserTTL))
}

// setGroup marshals a Group and writes it with the configured GroupTTL.
func (s *Store) setGroup(txn *badger.Txn, id string, g Group) error {
	val, err := json.Marshal(g)
	if err != nil {
		return err
	}
	return txn.SetEntry(badger.NewEntry(groupKey(id), val).WithTTL(s.cfg.GroupTTL))
}

// updateWithRetry runs fn in a Badger read-write transaction, retrying
// on badger.ErrConflict up to maxConflictRetries times. Respects context
// cancellation between retries.
func (s *Store) updateWithRetry(ctx context.Context, fn func(txn *badger.Txn) error) error {
	for range maxConflictRetries {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := s.db.Update(fn)
		if errors.Is(err, badger.ErrConflict) {
			// Sub-millisecond random jitter (0–500µs) desynchronises concurrent
			// conflicting transactions. Microseconds suffice because Badger's
			// MVCC conflict detection is in-process, not network-bound.
			time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond) //nolint:mnd
			continue
		}
		return err
	}
	return fmt.Errorf("conflict not resolved after %d retries: %w", maxConflictRetries, badger.ErrConflict)
}

// CreateUser creates a new user record keyed by token hash.
// Returns ErrUserExists if the hash is already present.
func (s *Store) CreateUser(ctx context.Context, hash string) error {
	return s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		_, err := txn.Get(userKey(hash))
		if err == nil {
			return ErrUserExists
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		u := User{CreatedAt: time.Now().Unix()}
		return s.setUser(txn, hash, u)
	})
}

// GetUser retrieves a user by token hash.
func (s *Store) GetUser(_ context.Context, hash string) (User, error) {
	var u User
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(userKey(hash))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return json.Unmarshal(val, &u)
		})
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return User{}, ErrUserNotFound
	}
	return u, err
}

// GetGroup retrieves a group by ID.
func (s *Store) GetGroup(_ context.Context, id string) (Group, error) {
	var g Group
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		g, err = getGroup(txn, id)
		return err
	})
	return g, err
}

// TouchUser re-writes a user record with a fresh TTL.
// If the same hash was touched within Config.TouchInterval the call is a no-op.
func (s *Store) TouchUser(ctx context.Context, hash string) error {
	key := "u:" + hash
	if s.touchThrottled(key) {
		return nil
	}
	err := s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		u, err := getUser(txn, hash)
		if err != nil {
			return err
		}
		return s.setUser(txn, hash, u)
	})
	if err != nil {
		// Revoke the cached timestamp so subsequent calls aren't throttled.
		// Without this, a failed write (e.g. the record TTL-expired between
		// the throttle check and the write) would suppress retries for the
		// rest of the interval, letting the TTL expire permanently.
		s.lastTouched.Delete(key)
	}
	return err
}

// TouchGroup re-writes a group record with a fresh TTL.
// If the same id was touched within Config.TouchInterval the call is a no-op.
func (s *Store) TouchGroup(ctx context.Context, id string) error {
	key := "g:" + id
	if s.touchThrottled(key) {
		return nil
	}
	err := s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		g, err := getGroup(txn, id)
		if err != nil {
			return err
		}
		return s.setGroup(txn, id, g)
	})
	if err != nil {
		// See TouchUser for rationale on clearing the throttle entry.
		s.lastTouched.Delete(key)
	}
	return err
}

// CreateGroup generates a unique group ID, creates the group record,
// and joins the user to it (leaving any previous group).
// It returns the new group ID and the previous group ID (empty if none).
func (s *Store) CreateGroup(ctx context.Context, userHash string) (string, string, error) {
	const maxRetries = 10
	for i := range maxRetries {
		id, err := group.GenerateGroupID()
		if err != nil {
			return "", "", fmt.Errorf("generate group id: %w", err)
		}

		oldGroupID, err := s.tryCreateGroup(ctx, userHash, id)
		if errors.Is(err, errGroupIDCollision) {
			s.logger.Warn("group ID collision", "group_id", id, "attempt", i+1)
			continue
		}
		if err != nil {
			return "", "", err
		}
		return id, oldGroupID, nil
	}
	return "", "", fmt.Errorf("failed to generate unique group id after %d retries", maxRetries)
}

// tryCreateGroup attempts a single transactional create for the given id.
// It returns the user's previous group ID and errGroupIDCollision if id is taken.
// oldGroupID is a named return captured by the closure; it is re-assigned on
// every OCC retry and always reflects the value read in the final committed transaction.
func (s *Store) tryCreateGroup(ctx context.Context, userHash, id string) (oldGroupID string, err error) {
	err = s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		// Check for collision.
		_, err := txn.Get(groupKey(id))
		if err == nil {
			return errGroupIDCollision
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		// Leave current group if any.
		u, err := getUser(txn, userHash)
		if err != nil {
			return err
		}
		oldGroupID = u.GroupID
		if err := s.leaveCurrentGroup(txn, userHash, &u); err != nil {
			return err
		}

		// Create the group.
		g := Group{Members: []string{userHash}, CreatedAt: time.Now().Unix()}
		if err := s.setGroup(txn, id, g); err != nil {
			return err
		}

		// Update user.
		u.GroupID = id
		return s.setUser(txn, userHash, u)
	})
	return oldGroupID, err
}

// JoinGroup adds a user to an existing group.
// It returns the previous group ID (empty if none) and any error.
func (s *Store) JoinGroup(ctx context.Context, userHash, groupID string) (string, error) {
	// Re-assigned on every OCC retry; always reflects the value read in the final committed transaction.
	var oldGroupID string
	var groupFull bool
	err := s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		groupFull = false

		u, err := getUser(txn, userHash)
		if err != nil {
			return err
		}
		// Already in this group; TTL refresh is handled by the auth middleware.
		// This assumes the group's Members list is consistent with the user's
		// GroupID field, which is guaranteed by the transaction atomicity of
		// every write path that touches both records.
		if u.GroupID == groupID {
			oldGroupID = ""
			return nil
		}

		// Check capacity BEFORE leaving the current group so that a
		// "group full" result never commits a half-finished leave.
		// Phantom members (TTL-expired users still listed in Members)
		// are filtered only when the group appears full, avoiding N DB
		// lookups on every join when there is already room.
		g, err := getGroup(txn, groupID)
		if err != nil {
			return err
		}
		if s.cfg.MaxGroupSize > 0 && len(g.Members) >= s.cfg.MaxGroupSize {
			g.Members = s.filterLiveMembers(txn, g.Members)
			if len(g.Members) >= s.cfg.MaxGroupSize {
				// Persist the cleaned member list so subsequent
				// rejects skip redundant phantom lookups.
				if err := s.setGroup(txn, groupID, g); err != nil {
					return err
				}
				// Return nil (not ErrGroupFull) so the transaction commits
				// the cleaned member list. Returning an error would abort
				// the transaction and discard the phantom-member cleanup.
				// The groupFull flag surfaces ErrGroupFull after commit.
				groupFull = true
				return nil
			}
		}

		// Leave current group if any.
		oldGroupID = u.GroupID
		if err := s.leaveCurrentGroup(txn, userHash, &u); err != nil {
			return err
		}

		g.Members = append(g.Members, userHash)
		if err := s.setGroup(txn, groupID, g); err != nil {
			return err
		}

		// Update user.
		u.GroupID = groupID
		return s.setUser(txn, userHash, u)
	})
	if err != nil {
		return "", err
	}
	if groupFull {
		return "", ErrGroupFull
	}
	return oldGroupID, nil
}

// LeaveGroup removes a user from their current group and returns the
// group ID the user was in. Retries on OCC conflicts from concurrent
// leaves on the same group.
func (s *Store) LeaveGroup(ctx context.Context, userHash string) (string, error) {
	// Re-assigned on every OCC retry; always reflects the value read in the final committed transaction.
	var groupID string
	err := s.updateWithRetry(ctx, func(txn *badger.Txn) error {
		u, err := getUser(txn, userHash)
		if err != nil {
			return err
		}
		if u.GroupID == "" {
			return ErrNotInGroup
		}
		groupID = u.GroupID
		if err := s.leaveCurrentGroup(txn, userHash, &u); err != nil {
			return err
		}
		return s.setUser(txn, userHash, u)
	})
	return groupID, err
}

// --- internal helpers (operate within an existing transaction) ---

func getUser(txn *badger.Txn, hash string) (User, error) {
	var u User
	item, err := txn.Get(userKey(hash))
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return u, ErrUserNotFound
		}
		return u, err
	}
	err = item.Value(func(val []byte) error {
		return json.Unmarshal(val, &u)
	})
	return u, err
}

func getGroup(txn *badger.Txn, id string) (Group, error) {
	var g Group
	item, err := txn.Get(groupKey(id))
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return g, ErrGroupNotFound
		}
		return g, err
	}
	err = item.Value(func(val []byte) error {
		return json.Unmarshal(val, &g)
	})
	return g, err
}

// leaveCurrentGroup removes the user from the group's member list and clears
// u.GroupID. If the member list becomes empty the group key is deleted
// immediately. u must be the already-fetched record for userHash.
//
// The caller is responsible for persisting u after this call returns. This is
// intentional: callers (CreateGroup, JoinGroup, LeaveGroup) modify u.GroupID
// after the leave (e.g. setting it to the new group), so persisting here would
// require a redundant extra write, increasing write amplification and OCC
// conflict probability.
func (s *Store) leaveCurrentGroup(txn *badger.Txn, userHash string, u *User) error {
	if u.GroupID == "" {
		return nil // not in a group
	}

	// Remove user from member list; delete group if now empty.
	g, err := getGroup(txn, u.GroupID)
	if errors.Is(err, ErrGroupNotFound) {
		// Orphaned reference: group key is missing but user still points to it.
		// Treat as a successful leave so the user isn't permanently stuck.
		s.logger.Warn("orphaned group reference", "group_id", u.GroupID, "user", userHash[:8])
	} else if err != nil {
		return err
	} else {
		g.Members = removeMember(g.Members, userHash)
		if len(g.Members) == 0 {
			if err := txn.Delete(groupKey(u.GroupID)); err != nil {
				return err
			}
		} else {
			if err := s.setGroup(txn, u.GroupID, g); err != nil {
				return err
			}
		}
	}

	u.GroupID = ""
	return nil
}

// filterLiveMembers returns a new slice containing only the members whose
// user records still exist in the database (i.e. have not TTL-expired).
// Members whose records cannot be read due to an unexpected DB error are kept
// (treated as live) to avoid incorrectly evicting users during transient failures.
func (s *Store) filterLiveMembers(txn *badger.Txn, members []string) []string {
	live := make([]string, 0, len(members))
	for _, m := range members {
		_, err := getUser(txn, m)
		if err == nil {
			live = append(live, m)
			continue
		}
		if errors.Is(err, ErrUserNotFound) {
			continue // confirmed expired phantom
		}
		// Unexpected error: assume live so a DB hiccup cannot evict real members.
		s.logger.Warn("error reading member during phantom filter", "member", m[:8], "error", err)
		live = append(live, m)
	}
	return live
}

// removeMember returns a copy of members with hash removed.
func removeMember(members []string, hash string) []string {
	result := make([]string, 0, len(members))
	for _, m := range members {
		if m != hash {
			result = append(result, m)
		}
	}
	return result
}

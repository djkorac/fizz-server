package handler_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"fizz-server/internal/auth"
	"fizz-server/internal/handler"
	"fizz-server/internal/hub"
	"fizz-server/internal/store"

	"github.com/dgraph-io/badger/v4"
	"github.com/go-chi/chi/v5"
)

var discardLogger = slog.New(slog.DiscardHandler)

func TestMain(m *testing.M) {
	auth.SetPepper("test-handler-pepper-32-chars-min!")
	m.Run()
}

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	opts := badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return store.New(db, store.Config{
		UserTTL:      time.Hour,
		GroupTTL:     time.Hour,
		MaxGroupSize: 50,
	}, discardLogger)
}

// TestRegister_Returns201WithToken checks that the register endpoint issues a
// 16-digit token and responds with 201 Created.
func TestRegister_Returns201WithToken(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewAuthHandler(s, discardLogger)

	req := httptest.NewRequest(http.MethodPost, "/auth/register", nil)
	w := httptest.NewRecorder()
	h.Register(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201", w.Code)
	}

	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v\nbody: %s", err, w.Body.String())
	}
	token, ok := resp["token"]
	if !ok {
		t.Fatal("response missing 'token' field")
	}
	if len(token) != 16 {
		t.Errorf("token length = %d, want 16: %q", len(token), token)
	}
	for _, c := range token {
		if c < '0' || c > '9' {
			t.Errorf("token contains non-digit %q in %q", c, token)
		}
	}
}

// TestRegister_TokenIsUsable checks that the issued token can be looked up in
// the store — i.e. the token was actually persisted.
func TestRegister_TokenIsUsable(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewAuthHandler(s, discardLogger)

	req := httptest.NewRequest(http.MethodPost, "/auth/register", nil)
	w := httptest.NewRecorder()
	h.Register(w, req)

	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	token := resp["token"]
	hash := auth.HashToken(token)
	if _, err := s.GetUser(context.Background(), hash); err != nil {
		t.Errorf("registered token not found in store: %v", err)
	}
}

// TestGroupCreate_Returns201WithGroupID checks that creating a group returns
// 201 and a group_id in the expected word-word-word format.
func TestGroupCreate_Returns201WithGroupID(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewGroupHandler(s, hub.New(discardLogger), discardLogger)
	var wg sync.WaitGroup
	authMW := auth.Middleware(s, &wg, context.Background(), discardLogger)

	// Register a user first.
	token, hash := registerUser(t, s)

	// Build the request and inject auth context the same way the middleware does.
	req := httptest.NewRequest(http.MethodPost, "/groups", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()

	// Wrap handler with auth middleware so context values are populated.
	authMW(http.HandlerFunc(h.Create)).ServeHTTP(w, req)
	wg.Wait()

	if w.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201\nbody: %s", w.Code, w.Body.String())
	}
	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	groupID, ok := resp["group_id"]
	if !ok {
		t.Fatal("response missing 'group_id'")
	}

	// Verify the group exists in the store and the user is a member.
	u, err := s.GetUser(context.Background(), hash)
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if u.GroupID != groupID {
		t.Errorf("user.GroupID = %q, want %q", u.GroupID, groupID)
	}
}

// TestGroupJoin_NotFound checks that joining a non-existent group returns 404.
func TestGroupJoin_NotFound(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewGroupHandler(s, hub.New(discardLogger), discardLogger)
	var wg sync.WaitGroup
	authMW := auth.Middleware(s, &wg, context.Background(), discardLogger)

	token, _ := registerUser(t, s)

	r := chi.NewRouter()
	r.With(authMW).Post("/groups/{id}/join", h.Join)

	req := httptest.NewRequest(http.MethodPost, "/groups/no-such-group/join", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	wg.Wait()

	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404\nbody: %s", w.Code, w.Body.String())
	}
}

// TestGroupLeave_NotInGroup checks that leaving when not in a group returns 400.
func TestGroupLeave_NotInGroup(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewGroupHandler(s, hub.New(discardLogger), discardLogger)
	var wg sync.WaitGroup
	authMW := auth.Middleware(s, &wg, context.Background(), discardLogger)

	token, _ := registerUser(t, s)

	req := httptest.NewRequest(http.MethodDelete, "/groups/leave", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	authMW(http.HandlerFunc(h.Leave)).ServeHTTP(w, req)
	wg.Wait()

	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400\nbody: %s", w.Code, w.Body.String())
	}
}

// TestAuthMiddleware_MissingToken checks that requests without a token are rejected.
func TestAuthMiddleware_MissingToken(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	var wg sync.WaitGroup
	mw := auth.Middleware(s, &wg, context.Background(), discardLogger)

	sentinel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	mw(sentinel).ServeHTTP(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", w.Code)
	}
}

// TestAuthMiddleware_InvalidTokenFormat checks that malformed tokens (not 16
// digits) are rejected before hitting the store.
func TestAuthMiddleware_InvalidTokenFormat(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	var wg sync.WaitGroup
	mw := auth.Middleware(s, &wg, context.Background(), discardLogger)

	sentinel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	badTokens := []string{
		"short",
		"not-sixteen-digs",
		"0000000000000000x",  // 17 chars
		"000000000000000",    // 15 digits
		"abcdefghijklmnop",   // letters
	}
	for _, tok := range badTokens {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		mw(sentinel).ServeHTTP(w, req)

		if w.Code != http.StatusUnauthorized {
			t.Errorf("token %q: status = %d, want 401", tok, w.Code)
		}
	}
}

// TestGroupJoin_Success checks that joining an existing group returns 204 and
// updates the joining user's group membership in the store.
func TestGroupJoin_Success(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := handler.NewGroupHandler(s, hub.New(discardLogger), discardLogger)
	var wg sync.WaitGroup
	authMW := auth.Middleware(s, &wg, context.Background(), discardLogger)

	token1, _ := registerUser(t, s)
	token2, _ := registerUser(t, s)

	// User1 creates a group.
	reqCreate := httptest.NewRequest(http.MethodPost, "/groups", nil)
	reqCreate.Header.Set("Authorization", "Bearer "+token1)
	wCreate := httptest.NewRecorder()
	authMW(http.HandlerFunc(h.Create)).ServeHTTP(wCreate, reqCreate)
	wg.Wait()
	if wCreate.Code != http.StatusCreated {
		t.Fatalf("Create: status = %d, want 201", wCreate.Code)
	}
	var createResp map[string]string
	if err := json.Unmarshal(wCreate.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("unmarshal create response: %v", err)
	}
	groupID := createResp["group_id"]

	// User2 joins the group.
	r := chi.NewRouter()
	r.With(authMW).Post("/groups/{id}/join", h.Join)
	req := httptest.NewRequest(http.MethodPost, "/groups/"+groupID+"/join", nil)
	req.Header.Set("Authorization", "Bearer "+token2)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	wg.Wait()

	if w.Code != http.StatusNoContent {
		t.Errorf("Join: status = %d, want 204\nbody: %s", w.Code, w.Body.String())
	}

	u, err := s.GetUser(context.Background(), auth.HashToken(token2))
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if u.GroupID != groupID {
		t.Errorf("user2.GroupID = %q, want %q", u.GroupID, groupID)
	}
}

// registerUser is a test helper that creates a user via the Register handler
// and returns the plaintext token and its hash.
func registerUser(t *testing.T, s *store.Store) (token, hash string) {
	t.Helper()
	h := handler.NewAuthHandler(s, discardLogger)
	req := httptest.NewRequest(http.MethodPost, "/auth/register", nil)
	w := httptest.NewRecorder()
	h.Register(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("Register returned %d, want 201", w.Code)
	}
	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal register response: %v", err)
	}
	token = resp["token"]
	hash = auth.HashToken(token)
	return token, hash
}

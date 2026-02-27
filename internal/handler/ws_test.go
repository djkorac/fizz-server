package handler_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"fizz-server/internal/auth"
	"fizz-server/internal/handler"
	"fizz-server/internal/hub"
	"fizz-server/internal/protocol"
	"fizz-server/internal/ratelimit"
	"fizz-server/internal/store"

	emoji "github.com/djkorac/fizz-emojis"
	"github.com/gorilla/websocket"
	"golang.org/x/time/rate"
)

var wsDiscardLogger = slog.New(slog.DiscardHandler)

// --- helpers ---

// wsServerURL converts an httptest server URL to a ws:// URL.
func wsServerURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// newWSEnv creates an in-memory store and a WSHandler-backed test server.
// The auth rate limiter is permissive (1000/s) so existing tests are unaffected.
func newWSEnv(t *testing.T) (*store.Store, *httptest.Server, *hub.Hub) {
	t.Helper()
	s := newTestStore(t)
	h := hub.New(wsDiscardLogger)
	connLimit := hub.NewIPConnLimit(10)
	userLimit := hub.NewUserConnLimit()
	var touchWG, connWG sync.WaitGroup
	authRL := ratelimit.NewTokenBucket(rate.Limit(1000), 1000, "")
	t.Cleanup(func() { authRL.Stop() })
	wsHandler := handler.NewWSHandler(handler.WSConfig{
		Store:       s,
		Hub:         h,
		ConnLimit:   connLimit,
		UserLimit:   userLimit,
		WSRateLimit: 100,
		AuthRL:      authRL,
		TouchWG:     &touchWG,
		TouchCtx:    context.Background(),
		ConnWG:      &connWG,
		Logger:      wsDiscardLogger,
	})
	srv := httptest.NewServer(http.HandlerFunc(wsHandler.Upgrade))
	t.Cleanup(func() {
		srv.Close()
		connWG.Wait()
		touchWG.Wait()
	})
	return s, srv, h
}

// waitForConns polls hub.ConnectedCount until it reaches want or the timeout
// expires. Replaces time.Sleep-based synchronization after auth handshakes.
func waitForConns(t *testing.T, h *hub.Hub, want int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for h.ConnectedCount() != want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for ConnectedCount=%d (got %d)", want, h.ConnectedCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// wsDial opens a WebSocket connection to srv.
func wsDial(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	conn, _, err := dialer.Dial(wsServerURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// readBinaryFrame reads one binary frame with a 3-second deadline.
func readBinaryFrame(t *testing.T, conn *websocket.Conn) []byte {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	msgType, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("expected binary message, got type %d", msgType)
	}
	return data
}

// readErrorCode reads an error frame and returns its error code.
func readErrorCode(t *testing.T, conn *websocket.Conn) uint8 {
	t.Helper()
	data := readBinaryFrame(t, conn)
	msg, err := protocol.Decode(data)
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	if msg.Type != protocol.TypeError {
		t.Fatalf("expected error frame, got type 0x%02x", msg.Type)
	}
	return msg.ErrorCode
}

// wsSetupUser registers a new user in the store without a group.
func wsSetupUser(t *testing.T, s *store.Store) string {
	t.Helper()
	tok, err := auth.GenerateToken()
	if err != nil {
		t.Fatalf("generate token: %v", err)
	}
	if err := s.CreateUser(context.Background(), auth.HashToken(tok)); err != nil {
		t.Fatalf("create user: %v", err)
	}
	return tok
}

// wsSetupUserInGroup registers a new user and creates a group for them.
func wsSetupUserInGroup(t *testing.T, s *store.Store) (token, groupID string) {
	t.Helper()
	tok := wsSetupUser(t, s)
	gid, _, err := s.CreateGroup(context.Background(), auth.HashToken(tok))
	if err != nil {
		t.Fatalf("create group: %v", err)
	}
	return tok, gid
}

// wsAuth sends an auth frame for the given token.
func wsAuth(t *testing.T, conn *websocket.Conn, token string) {
	t.Helper()
	frame := protocol.EncodeAuth(token)
	if err := conn.WriteMessage(websocket.BinaryMessage, frame[:]); err != nil {
		t.Fatalf("send auth: %v", err)
	}
}

// firstValidEmojiID returns any registered emoji ID from the shared registry.
func firstValidEmojiID() uint16 {
	for _, id := range emoji.All() {
		return id
	}
	panic("emoji registry is empty")
}

// --- authPump tests ---

// TestWSAuth_TextMessage verifies that a text message instead of a binary auth
// frame is rejected with ErrCodeInvalidMsg.
func TestWSAuth_TextMessage(t *testing.T) {
	t.Parallel()
	_, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	if err := conn.WriteMessage(websocket.TextMessage, []byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}

	if got := readErrorCode(t, conn); got != protocol.ErrCodeInvalidMsg {
		t.Errorf("error code = %d, want ErrCodeInvalidMsg (%d)", got, protocol.ErrCodeInvalidMsg)
	}
}

// TestWSAuth_MalformedFrame verifies that a binary frame with wrong length is
// rejected with ErrCodeInvalidMsg.
func TestWSAuth_MalformedFrame(t *testing.T) {
	t.Parallel()
	_, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	if err := conn.WriteMessage(websocket.BinaryMessage, []byte{0x01, 0x03, 0x00}); err != nil {
		t.Fatalf("write: %v", err)
	}

	if got := readErrorCode(t, conn); got != protocol.ErrCodeInvalidMsg {
		t.Errorf("error code = %d, want ErrCodeInvalidMsg (%d)", got, protocol.ErrCodeInvalidMsg)
	}
}

// TestWSAuth_UnknownToken verifies that a valid auth frame with an unregistered
// token is rejected with ErrCodeUnauthorized.
func TestWSAuth_UnknownToken(t *testing.T) {
	t.Parallel()
	_, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	wsAuth(t, conn, "9999999999999999") // valid format, not registered

	if got := readErrorCode(t, conn); got != protocol.ErrCodeUnauthorized {
		t.Errorf("error code = %d, want ErrCodeUnauthorized (%d)", got, protocol.ErrCodeUnauthorized)
	}
}

// TestWSAuth_UserNotInGroup verifies that a registered user with no group is
// rejected with ErrCodeNotInGroup.
func TestWSAuth_UserNotInGroup(t *testing.T) {
	t.Parallel()
	s, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	token := wsSetupUser(t, s)
	wsAuth(t, conn, token)

	if got := readErrorCode(t, conn); got != protocol.ErrCodeNotInGroup {
		t.Errorf("error code = %d, want ErrCodeNotInGroup (%d)", got, protocol.ErrCodeNotInGroup)
	}
}

// TestWSAuth_SuccessEntersReadPump verifies that successful auth transitions
// the connection into the read loop: a subsequent invalid emoji frame returns
// ErrCodeInvalidMsg (not an auth error), proving we are past authPump.
func TestWSAuth_SuccessEntersReadPump(t *testing.T) {
	t.Parallel()
	s, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	token, _ := wsSetupUserInGroup(t, s)
	wsAuth(t, conn, token)

	// Two-byte frame is too short for an emoji — readPump rejects it.
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte{0x01, 0x01}); err != nil {
		t.Fatalf("write: %v", err)
	}

	if got := readErrorCode(t, conn); got != protocol.ErrCodeInvalidMsg {
		t.Errorf("error code = %d, want ErrCodeInvalidMsg (%d)", got, protocol.ErrCodeInvalidMsg)
	}
}

// --- readPump tests ---

// TestWSReadPump_NonBinaryMessage verifies that a text message after a
// successful auth triggers ErrCodeInvalidMsg and does not close the connection.
func TestWSReadPump_NonBinaryMessage(t *testing.T) {
	t.Parallel()
	s, srv, _ := newWSEnv(t)
	conn := wsDial(t, srv)

	token, _ := wsSetupUserInGroup(t, s)
	wsAuth(t, conn, token)

	if err := conn.WriteMessage(websocket.TextMessage, []byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}

	if got := readErrorCode(t, conn); got != protocol.ErrCodeInvalidMsg {
		t.Errorf("error code = %d, want ErrCodeInvalidMsg (%d)", got, protocol.ErrCodeInvalidMsg)
	}
}

// TestWSReadPump_EmojiBroadcast verifies that a valid emoji from one user is
// delivered to another user in the same group.
func TestWSReadPump_EmojiBroadcast(t *testing.T) {
	t.Parallel()
	s, srv, h := newWSEnv(t)

	tokenA, groupID := wsSetupUserInGroup(t, s)
	tokenB := wsSetupUser(t, s)
	if _, err := s.JoinGroup(context.Background(), auth.HashToken(tokenB), groupID); err != nil {
		t.Fatalf("join group: %v", err)
	}

	connA := wsDial(t, srv)
	connB := wsDial(t, srv)
	wsAuth(t, connA, tokenA)
	wsAuth(t, connB, tokenB)

	// Wait for both connections to be registered in the hub.
	waitForConns(t, h, 2)

	emojiID := firstValidEmojiID()
	frame := protocol.EncodeEmoji(emojiID)
	if err := connA.WriteMessage(websocket.BinaryMessage, frame[:]); err != nil {
		t.Fatalf("send emoji: %v", err)
	}

	data := readBinaryFrame(t, connB)
	msg, err := protocol.Decode(data)
	if err != nil {
		t.Fatalf("decode received frame: %v", err)
	}
	if msg.Type != protocol.TypeEmoji {
		t.Errorf("frame type = 0x%02x, want TypeEmoji (0x%02x)", msg.Type, protocol.TypeEmoji)
	}
	if msg.EmojiID != emojiID {
		t.Errorf("emoji ID = %d, want %d", msg.EmojiID, emojiID)
	}
}

// TestWSAuth_RateLimited verifies that once the per-IP auth rate limit is
// exhausted, authPump returns ErrCodeRateLimited before reading any frame.
func TestWSAuth_RateLimited(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := hub.New(wsDiscardLogger)
	connLimit := hub.NewIPConnLimit(100)
	userLimit := hub.NewUserConnLimit()
	var touchWG, connWG sync.WaitGroup
	// rate.Limit(0) with burst=1: one token, never refills — deterministic.
	authRL := ratelimit.NewTokenBucket(rate.Limit(0), 1, "")
	t.Cleanup(func() { authRL.Stop() })
	wsHandler := handler.NewWSHandler(handler.WSConfig{
		Store:       s,
		Hub:         h,
		ConnLimit:   connLimit,
		UserLimit:   userLimit,
		WSRateLimit: 100,
		AuthRL:      authRL,
		TouchWG:     &touchWG,
		TouchCtx:    context.Background(),
		ConnWG:      &connWG,
		Logger:      wsDiscardLogger,
	})
	srv := httptest.NewServer(http.HandlerFunc(wsHandler.Upgrade))
	t.Cleanup(func() {
		srv.Close()
		connWG.Wait()
		touchWG.Wait()
	})

	// First connection consumes the sole burst token; store lookup fails → ErrCodeUnauthorized.
	conn1 := wsDial(t, srv)
	wsAuth(t, conn1, "9999999999999999")
	if got := readErrorCode(t, conn1); got != protocol.ErrCodeUnauthorized {
		t.Errorf("first attempt: code = %d, want ErrCodeUnauthorized (%d)", got, protocol.ErrCodeUnauthorized)
	}

	// Second connection: bucket is empty; authPump fires before ReadMessage → ErrCodeRateLimited.
	conn2 := wsDial(t, srv)
	if got := readErrorCode(t, conn2); got != protocol.ErrCodeRateLimited {
		t.Errorf("second attempt: code = %d, want ErrCodeRateLimited (%d)", got, protocol.ErrCodeRateLimited)
	}
}

// TestWSAuth_RateLimitReleasesConnSlot verifies that a rate-limited authPump
// releases the IPConnLimit slot so subsequent connections are not blocked.
func TestWSAuth_RateLimitReleasesConnSlot(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	h := hub.New(wsDiscardLogger)
	connLimit := hub.NewIPConnLimit(2) // tight limit to catch any slot leak
	userLimit := hub.NewUserConnLimit()
	var touchWG, connWG sync.WaitGroup
	authRL := ratelimit.NewTokenBucket(rate.Limit(0), 1, "")
	t.Cleanup(func() { authRL.Stop() })
	wsHandler := handler.NewWSHandler(handler.WSConfig{
		Store:       s,
		Hub:         h,
		ConnLimit:   connLimit,
		UserLimit:   userLimit,
		WSRateLimit: 100,
		AuthRL:      authRL,
		TouchWG:     &touchWG,
		TouchCtx:    context.Background(),
		ConnWG:      &connWG,
		Logger:      wsDiscardLogger,
	})
	srv := httptest.NewServer(http.HandlerFunc(wsHandler.Upgrade))
	t.Cleanup(func() {
		srv.Close()
		connWG.Wait()
		touchWG.Wait()
	})

	// Consume the burst token.
	conn1 := wsDial(t, srv)
	wsAuth(t, conn1, "9999999999999999")
	readErrorCode(t, conn1)

	// Two more connections hit the rate limit. If slots are not released the
	// third dial would fail at the upgrade level (maxConnsPerIP=2).
	for range 2 {
		conn := wsDial(t, srv)
		if got := readErrorCode(t, conn); got != protocol.ErrCodeRateLimited {
			t.Errorf("expected ErrCodeRateLimited (%d), got %d", protocol.ErrCodeRateLimited, got)
		}
	}
}

// TestWSUserDisplacement verifies that a second connection for the same user
// closes the first connection with CloseNormalClosure.
func TestWSUserDisplacement(t *testing.T) {
	t.Parallel()
	s, srv, h := newWSEnv(t)

	token, _ := wsSetupUserInGroup(t, s)

	conn1 := wsDial(t, srv)
	wsAuth(t, conn1, token)
	waitForConns(t, h, 1) // wait for conn1 to be registered in the hub

	conn2 := wsDial(t, srv)
	wsAuth(t, conn2, token)

	// conn1 should receive a close frame with CloseNormalClosure.
	conn1.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err := conn1.ReadMessage()
	if err == nil {
		t.Fatal("expected conn1 to be closed after displacement, got nil error")
	}
	var closeErr *websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("expected *websocket.CloseError, got %T: %v", err, err)
	}
	if closeErr.Code != websocket.CloseNormalClosure {
		t.Errorf("close code = %d, want CloseNormalClosure (%d)", closeErr.Code, websocket.CloseNormalClosure)
	}
}

package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"fizz-server/internal/auth"
	"fizz-server/internal/httputil"
	"fizz-server/internal/hub"
	"fizz-server/internal/protocol"
	"fizz-server/internal/ratelimit"
	"fizz-server/internal/store"

	emoji "github.com/djkorac/fizz-emojis"

	"github.com/gorilla/websocket"
)

const (
	// wsReadBufSize is the I/O read buffer for the WebSocket connection.
	// 512 bytes comfortably fits emoji frames (exactly 4 bytes) plus
	// WebSocket framing overhead.
	wsReadBufSize = 512

	// wsWriteBufSize is the I/O write buffer for the WebSocket connection.
	wsWriteBufSize = 512

	// wsReadLimit is the maximum incoming message size in bytes.
	wsReadLimit = 512

	// wsSendBufSize is the channel buffer for outbound messages per connection.
	wsSendBufSize = 64

	// WSAuthTimeout is the deadline for receiving the first auth frame.
	WSAuthTimeout = 5 * time.Second
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  wsReadBufSize,
	WriteBufferSize: wsWriteBufSize,
	// CheckOrigin is a CSRF defence only; actual authentication happens via
	// the auth frame inside the WebSocket connection. See isWebOrigin below.
	CheckOrigin: func(r *http.Request) bool {
		origin := r.Header.Get("Origin")

		// If there is no Origin header, it's a non-browser client.
		// Allow it.
		if origin == "" {
			return true
		}

		// If an Origin is present, reject http/https origins (browser web pages).
		return !isWebOrigin(origin)
	},
}

// isWebOrigin reports whether origin looks like a browser web page (http:// or
// https://). This is used as a CSRF mitigation: browsers always send an Origin
// header on cross-origin WebSocket upgrades, so rejecting http/https origins
// prevents a malicious web page from silently connecting to this server on
// behalf of a user. Non-browser clients (the desktop app, curl, scripts) either
// omit Origin entirely or send a non-http scheme, and are allowed through.
// This is not an authentication mechanism — a script can trivially omit or
// forge Origin — it only guards against passive browser-based CSRF.
func isWebOrigin(origin string) bool {
	return strings.HasPrefix(origin, "http://") || strings.HasPrefix(origin, "https://")
}

// WSConfig holds the dependencies for a WSHandler.
type WSConfig struct {
	Store           *store.Store
	Hub             *hub.Hub
	ConnLimit       *hub.IPConnLimit
	UserLimit       *hub.UserConnLimit
	WSRateLimit     int
	AuthRL          *ratelimit.TokenBucket
	TrustedIPHeader string
	TouchWG         *sync.WaitGroup
	TouchCtx        context.Context
	ConnWG          *sync.WaitGroup
	Logger          *slog.Logger
}

type WSHandler struct {
	store           *store.Store
	hub             *hub.Hub
	connLimit       *hub.IPConnLimit
	userLimit       *hub.UserConnLimit
	wsRateLimit     int
	authRL          *ratelimit.TokenBucket
	trustedIPHeader string
	touchWG         *sync.WaitGroup
	touchCtx        context.Context
	connWG          *sync.WaitGroup
	logger          *slog.Logger
}

func NewWSHandler(cfg WSConfig) *WSHandler {
	return &WSHandler{
		store:           cfg.Store,
		hub:             cfg.Hub,
		connLimit:       cfg.ConnLimit,
		userLimit:       cfg.UserLimit,
		wsRateLimit:     cfg.WSRateLimit,
		authRL:          cfg.AuthRL,
		trustedIPHeader: cfg.TrustedIPHeader,
		touchWG:         cfg.TouchWG,
		touchCtx:        cfg.TouchCtx,
		connWG:          cfg.ConnWG,
		logger:          cfg.Logger,
	}
}

func (h *WSHandler) Upgrade(w http.ResponseWriter, r *http.Request) {
	ip := ratelimit.ClientIP(r, h.trustedIPHeader)
	if !h.connLimit.AllowIP(ip) {
		httputil.WriteJSONError(w, "too many connections", http.StatusTooManyRequests)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.connLimit.ReleaseIP(ip)
		h.logger.Error("upgrade error", "error", err)
		return
	}

	h.connWG.Go(func() { h.authPump(ws, ip) })
}

func (h *WSHandler) authPump(ws *websocket.Conn, ip string) {
	// Resource ownership flags. Each flag tracks whether this function still
	// owns the corresponding resource. On early return the deferred cleanup
	// releases whichever resources have been acquired. When the read/write
	// pumps are started successfully, all flags are cleared (ownership
	// transfers to the pumps' own defers) and this defer becomes a no-op.
	var conn *hub.Conn
	var claimed, registered, ipClaimed bool
	ipClaimed = true
	defer func() {
		if registered {
			h.hub.Unregister(conn)
		}
		if claimed {
			h.userLimit.Release(conn.UserHash, conn)
		}
		if ipClaimed {
			ws.Close()
			h.connLimit.ReleaseIP(ip)
		}
	}()

	// Enforce a tight deadline for the auth frame.
	ws.SetReadDeadline(time.Now().Add(WSAuthTimeout))
	ws.SetReadLimit(wsReadLimit)

	if !h.authRL.Allow(ip) {
		writeError(ws, protocol.ErrCodeRateLimited)
		return
	}

	msgType, data, err := ws.ReadMessage()
	if err != nil || msgType != websocket.BinaryMessage {
		writeError(ws, protocol.ErrCodeInvalidMsg)
		return
	}

	token, err := protocol.DecodeAuthFrame(data)
	if err != nil {
		writeError(ws, protocol.ErrCodeInvalidMsg)
		return
	}

	hash := auth.HashToken(token)
	// context.Background() is used for all store calls in authPump because
	// the WebSocket upgrade has already completed — there is no HTTP request
	// context to propagate. Connection lifecycle (and thus cancellation) is
	// managed by the WS read/write pumps, not HTTP request cancellation.
	u, err := h.store.GetUser(context.Background(), hash)
	if err != nil {
		if !errors.Is(err, store.ErrUserNotFound) {
			h.logger.Error("GetUser error", "error", err)
		}
		writeError(ws, protocol.ErrCodeUnauthorized)
		return
	}

	if u.GroupID == "" {
		writeError(ws, protocol.ErrCodeNotInGroup)
		return
	}

	if _, err := h.store.GetGroup(context.Background(), u.GroupID); err != nil {
		if !errors.Is(err, store.ErrGroupNotFound) {
			h.logger.Error("GetGroup error", "error", err)
		}
		writeError(ws, protocol.ErrCodeNotInGroup)
		return
	}

	// Refresh TTLs in the background (mirrors what the HTTP middleware does).
	h.touchWG.Go(func() {
		if err := h.store.TouchUser(h.touchCtx, hash); err != nil {
			h.logger.Error("touch user failed", "error", err)
		}
	})
	h.touchWG.Go(func() {
		if err := h.store.TouchGroup(h.touchCtx, u.GroupID); err != nil && !errors.Is(err, store.ErrGroupNotFound) {
			h.logger.Error("touch group failed", "error", err)
		}
	})

	conn = &hub.Conn{
		WS:       ws,
		UserHash: hash,
		GroupID:  u.GroupID,
		IP:       ip,
		Send:     make(chan hub.Frame, wsSendBufSize),
		Limiter:  ratelimit.NewFixedWindow(h.wsRateLimit, time.Second),
	}

	// Enforce one connection per user: displace any existing connection.
	// Run the close handshake in a goroutine so the new connection's
	// pumps start immediately rather than blocking on the old
	// connection's close handshake.
	if old := h.userLimit.Claim(hash, conn); old != nil {
		h.connWG.Go(func() {
			old.WS.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "replaced by new connection"),
				time.Now().Add(2*time.Second), //nolint:mnd
			)
			old.WS.Close()
		})
	}
	claimed = true

	if !h.hub.Register(conn) {
		// Hub is draining (server shutting down). Close this connection
		// the same way CloseAll does for already-registered ones.
		conn.WS.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down"),
			time.Now().Add(hub.WriteWait()),
		)
		return
	}
	registered = true

	// Post-registration group integrity check: close the TOCTOU window
	// between the auth read and hub registration. A concurrent REST call
	// (/groups/leave, /groups/{id}/join, /groups/create) could have changed
	// the user's group after we read it but before Register completed. Re-read
	// the user now that we are registered; if the group changed, the REST
	// handler's CloseUser missed us and we must evict ourselves.
	//
	// Note: this does not re-verify that the group key still exists in the
	// store. A concurrent delete is only possible if *this* user was the
	// last member and left, which would change u2.GroupID and be caught
	// below. An externally deleted group with a valid user reference would
	// require a store-level invariant violation.
	u2, err := h.store.GetUser(context.Background(), hash)
	if err != nil {
		if !errors.Is(err, store.ErrUserNotFound) {
			h.logger.Error("TOCTOU GetUser error", "error", err)
		}
		writeError(ws, protocol.ErrCodeNotInGroup)
		return
	}
	if u2.GroupID != u.GroupID {
		writeError(ws, protocol.ErrCodeNotInGroup)
		return
	}

	// Hand off to pumps. Cleanup is split between the two pumps' defers,
	// so clear the flags to make this defer a no-op.
	//
	// readPump runs inline (not via go), so this goroutine does not return
	// until readPump exits. Because connWG tracks this goroutine, readPump
	// is implicitly covered by connWG.Wait() during shutdown — no separate
	// WaitGroup entry is needed for it. readPump's defer handles hub
	// unregistration and user-limit release.
	//
	// writePump is spawned separately and is not added to any WaitGroup.
	// That is safe: it exits as soon as readPump's deferred Unregister closes
	// c.Send, and writePump never accesses the store, so it cannot race with
	// db.Close(). writePump's defer closes the WebSocket and releases the
	// IP connection slot, ensuring the slot is not freed while the socket
	// is still open.
	claimed, registered, ipClaimed = false, false, false
	go h.writePump(conn)
	h.readPump(conn) // runs in this goroutine; cleans up on return
}

func writeError(ws *websocket.Conn, code uint8) {
	b := protocol.EncodeError(code)
	ws.SetWriteDeadline(time.Now().Add(2 * time.Second)) //nolint:mnd
	ws.WriteMessage(websocket.BinaryMessage, b[:])
}

func (h *WSHandler) readPump(c *hub.Conn) {
	defer func() {
		h.hub.Unregister(c)
		h.userLimit.Release(c.UserHash, c)
	}()

	c.WS.SetReadLimit(wsReadLimit)
	c.WS.SetReadDeadline(time.Now().Add(hub.PongWait()))
	c.WS.SetPongHandler(func(string) error {
		c.WS.SetReadDeadline(time.Now().Add(hub.PongWait()))
		return nil
	})

	for {
		msgType, data, err := c.WS.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(
				err,
				websocket.CloseGoingAway,
				websocket.CloseNormalClosure,
				websocket.CloseAbnormalClosure,
			) {
				h.logger.Error("read error", "error", err)
			}
			return
		}

		if !c.Limiter.Allow() {
			sendError(c, protocol.ErrCodeRateLimited)
			continue
		}

		if msgType != websocket.BinaryMessage {
			sendError(c, protocol.ErrCodeInvalidMsg)
			continue
		}

		// Validate the frame in place.
		frame, err := protocol.ValidateEmojiFrame(data, emoji.Valid)
		if err != nil {
			sendError(c, protocol.ErrCodeInvalidMsg)
			continue
		}

		// Build a value-type frame — copied by value into each recipient's
		// channel, so no heap allocation and no aliasing with ReadMessage's
		// reusable buffer.
		var f hub.Frame
		copy(f.Data[:], frame)
		h.hub.Broadcast(c.GroupID, f, c.UserHash)
	}
}

func (h *WSHandler) writePump(c *hub.Conn) {
	ticker := time.NewTicker(hub.PingPeriod())
	defer ticker.Stop()
	defer func() {
		c.WS.Close()
		h.connLimit.ReleaseIP(c.IP)
	}()

	for {
		select {
		case msg, ok := <-c.Send:
			c.WS.SetWriteDeadline(time.Now().Add(hub.WriteWait()))
			if !ok {
				c.WS.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				return
			}

			// Use NextWriter so the first frame and any already-queued
			// frames are coalesced into a single WebSocket binary message
			// (one syscall). The resulting message may contain multiple
			// 4-byte frames; clients must process it in 4-byte chunks
			// (see hub.Frame wire protocol).
			w, err := c.WS.NextWriter(websocket.BinaryMessage)
			if err != nil {
				return
			}
			if _, err := w.Write(msg.Bytes()); err != nil {
				w.Close()
				return
			}
			// Snapshot the current buffer length rather than draining until
			// empty. Draining until empty could loop indefinitely if messages
			// arrive faster than they are written, starving the ping ticker
			// and potentially violating the write deadline.
			for n := len(c.Send); n > 0; n-- {
				queued, ok := <-c.Send
				if !ok {
					w.Close()
					c.WS.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
					return
				}
				if _, err := w.Write(queued.Bytes()); err != nil {
					w.Close()
					return
				}
			}
			if err := w.Close(); err != nil {
				return
			}
		case <-ticker.C:
			c.WS.SetWriteDeadline(time.Now().Add(hub.WriteWait()))
			if err := c.WS.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// sendError enqueues an error frame on c.Send without blocking. If the
// channel is full the frame is silently dropped: the client is already
// unresponsive (writePump has stalled), so it will be disconnected by the
// write deadline. A blocking send here would deadlock readPump.
func sendError(c *hub.Conn, code uint8) {
	b := protocol.EncodeError(code)
	var f hub.Frame
	copy(f.Data[:], b[:])
	select {
	case c.Send <- f:
	default:
	}
}

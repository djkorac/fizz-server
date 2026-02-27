package hub

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"fizz-server/internal/hash"
	"fizz-server/internal/ratelimit"

	"github.com/gorilla/websocket"
)

const (
	// WebSocket timing parameters. Constraints:
	// - writeWait < pongWait: a write stall must be detected before a pong timeout.
	// - pingPeriod < pongWait: pings must arrive before the read deadline fires.
	// - closeHandshakeWait: how long to wait for a clean close ACK on shutdown;
	//   too long delays shutdown, too short drops confirmations.
	writeWait          = 10 * time.Second
	pongWait           = 60 * time.Second
	pingPeriod         = (pongWait * 9) / 10 //nolint:mnd // 90% of pongWait; 10% margin for network latency and scheduling jitter
	closeHandshakeWait = 2 * time.Second

	// numShards controls lock-contention vs memory trade-off for the hub's
	// group map. 64 is a reasonable balance for expected concurrency levels.
	// The same value is used in connlimit and ratelimit.
	numShards = 64
)

// Frame is a fixed-size value type carried by the Send channel.
// Passing it by value avoids a heap allocation per message.
//
// Wire protocol: each outbound WebSocket binary message consists of one or
// more concatenated 4-byte frames. Clients must read incoming messages in
// 4-byte chunks; each chunk is a single event (emoji or error). Multiple
// frames may be delivered in one message when the server coalesces a burst.
type Frame struct {
	Data [4]byte
}

// Bytes returns the frame as a slice.
func (f Frame) Bytes() []byte { return f.Data[:] }

// Conn represents a single WebSocket connection.
//
// All fields must be initialised before [Hub.Register] is called and must not
// be mutated afterwards. The hub uses GroupID as a sharding key; mutating it
// after registration would corrupt the group map and leak the connection.
type Conn struct {
	WS        *websocket.Conn
	UserHash  string
	GroupID   string
	IP        string
	Send      chan Frame
	Limiter   *ratelimit.FixedWindow
	closeOnce sync.Once
}

// closeSend closes the Send channel exactly once.
// Called from Unregister (via readPump's defer) so that writePump always
// receives the close signal only after readPump has exited.
func (c *Conn) closeSend() {
	c.closeOnce.Do(func() { close(c.Send) })
}

type shard struct {
	mu     sync.RWMutex
	groups map[string]map[*Conn]struct{}
}

// Hub manages per-group WebSocket connections and broadcasts.
type Hub struct {
	logger         *slog.Logger
	shards         [numShards]shard
	closeWG        sync.WaitGroup // tracks goroutines spawned by CloseUser
	connectedCount atomic.Int64   // current connected clients (gauge)
	broadcastCount atomic.Int64   // total messages broadcast
	droppedMsgs    atomic.Int64   // total messages dropped due to slow consumers
	draining       atomic.Bool    // set by CloseAll; causes Register to reject new connections
}

// New returns a new Hub.
func New(logger *slog.Logger) *Hub {
	h := &Hub{logger: logger}
	for i := range h.shards {
		h.shards[i].groups = make(map[string]map[*Conn]struct{})
	}
	return h
}

func (h *Hub) getShard(groupID string) *shard {
	return &h.shards[hash.FNV32a(groupID)%numShards]
}

// Register adds a connection to its group.
// It returns false without registering if the hub is draining (CloseAll has
// been called). Callers must close the connection themselves in that case.
func (h *Hub) Register(c *Conn) bool {
	s := h.getShard(c.GroupID)
	s.mu.Lock()
	defer s.mu.Unlock()
	// Re-check inside the lock: CloseAll holds each shard lock while it
	// sweeps, so this check and CloseAll's sweep are mutually exclusive for
	// any given shard. If draining is true here, CloseAll has already passed
	// this shard and will never see this connection.
	if h.draining.Load() {
		return false
	}
	conns, ok := s.groups[c.GroupID]
	if !ok {
		conns = make(map[*Conn]struct{})
		s.groups[c.GroupID] = conns
	}
	conns[c] = struct{}{}
	h.connectedCount.Add(1)
	return true
}

// Unregister removes a connection and cleans up empty groups.
// It always closes c.Send via closeOnce, even if CloseAll already removed
// the connection from the map, so that writePump is always unblocked.
func (h *Hub) Unregister(c *Conn) {
	s := h.getShard(c.GroupID)
	s.mu.Lock()
	conns, ok := s.groups[c.GroupID]
	if ok {
		if _, exists := conns[c]; exists {
			delete(conns, c)
			if len(conns) == 0 {
				delete(s.groups, c.GroupID)
			}
			h.connectedCount.Add(-1)
		}
	}
	// Unlock manually (not deferred) so closeSend runs outside the lock,
	// keeping lock hold time minimal.
	s.mu.Unlock()
	c.closeSend()
}

// Broadcast sends a frame to all connections in the group except the sender.
func (h *Hub) Broadcast(groupID string, msg Frame, senderHash string) {
	s := h.getShard(groupID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	conns, ok := s.groups[groupID]
	if !ok {
		return
	}
	for c := range conns {
		if c.UserHash == senderHash {
			continue
		}
		// Non-blocking send; drop message for slow consumers.
		select {
		case c.Send <- msg:
			h.broadcastCount.Add(1)
		default:
			n := h.droppedMsgs.Add(1)
			if n&(n-1) == 0 { // log at powers of 2 to avoid flooding under sustained backpressure
				h.logger.Warn("dropped message for slow consumer",
					"user", c.UserHash[:8],
					"group", groupID,
					"total_dropped", n,
				)
			}
		}
	}
}

// CloseUser gracefully closes all WebSocket connections for a user in
// the given group. Targets a single shard instead of scanning all shards.
//
// Between RUnlock and the spawned goroutine running, CloseAll (or another
// close path like writePump's defer) may close the same connection.  This
// is safe: gorilla/websocket's WriteControl serialises through an internal
// mutex, and net.Conn.Close is idempotent.
func (h *Hub) CloseUser(userHash, groupID string) {
	var toClose []*Conn
	s := h.getShard(groupID)
	s.mu.RLock()
	if conns, ok := s.groups[groupID]; ok {
		for c := range conns {
			if c.UserHash == userHash {
				toClose = append(toClose, c)
			}
		}
	}
	s.mu.RUnlock()

	for _, c := range toClose {
		h.closeWG.Go(func() {
			c.WS.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "left group"),
				time.Now().Add(closeHandshakeWait),
			)
			c.WS.Close()
		})
	}
}

// CloseAll gracefully closes every WebSocket connection.
// After CloseAll returns, Register will reject any new connections.
func (h *Hub) CloseAll() {
	// Wait for any in-flight CloseUser goroutines to finish before we
	// sweep the shard maps, so they don't outlive shutdown.
	h.closeWG.Wait()

	// Mark draining before acquiring any shard lock.  Register checks
	// draining inside the same shard lock, so the two operations are
	// mutually exclusive per shard: a connection either lands in the map
	// before we sweep it (and we close it below) or it sees draining==true
	// inside Register and closes itself.
	h.draining.Store(true)

	// Phase 1: collect all connections and clear every shard map under its
	// lock before doing any network I/O.
	var toClose []*Conn
	for i := range h.shards {
		s := &h.shards[i]
		s.mu.Lock()
		for gid, conns := range s.groups {
			for c := range conns {
				toClose = append(toClose, c)
			}
			delete(s.groups, gid)
		}
		s.mu.Unlock()
	}

	// Phase 2: close all connections in parallel so that a single stuck
	// client cannot serialize the entire shutdown into O(N × writeWait).
	var wg sync.WaitGroup
	for _, c := range toClose {
		wg.Go(func() {
			c.WS.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down"),
				time.Now().Add(closeHandshakeWait),
			)
			c.WS.Close()
			// Do not close c.Send here. readPump's deferred Unregister will
			// call closeSend() once readPump exits, ensuring no concurrent
			// sendError call races with a close on the same channel.
			h.connectedCount.Add(-1)
		})
	}
	wg.Wait()

	// Wait a second time for any CloseUser goroutines that were spawned
	// between the first closeWG.Wait() and draining being set to true.
	h.closeWG.Wait()
}

// ConnectedCount returns the current number of connected WebSocket clients.
func (h *Hub) ConnectedCount() int64 { return h.connectedCount.Load() }

// BroadcastCount returns the total number of messages broadcast.
func (h *Hub) BroadcastCount() int64 { return h.broadcastCount.Load() }

// DroppedMsgs returns the total number of messages dropped due to slow consumers.
func (h *Hub) DroppedMsgs() int64 { return h.droppedMsgs.Load() }

// PingPeriod is exported for use by the write loop.
func PingPeriod() time.Duration { return pingPeriod }

// PongWait is exported for use by the read loop.
func PongWait() time.Duration { return pongWait }

// WriteWait is exported for use by the write loop.
func WriteWait() time.Duration { return writeWait }

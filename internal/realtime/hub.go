package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type client struct {
	stop func()
	out  chan []byte
}
type Hub struct {
	mu      sync.Mutex
	clients map[uuid.UUID]map[*client]struct{}
	closed  bool
	age     time.Duration
	origins map[string]bool
}

func New(age time.Duration, origins []string) *Hub {
	h := &Hub{age: age, clients: make(map[uuid.UUID]map[*client]struct{}), origins: make(map[string]bool)}
	for _, s := range origins {
		h.origins[s] = true
	}
	return h
}
func (h *Hub) Publish(user uuid.UUID, n notification.Item) bool {
	b, e := json.Marshal(struct {
		Type         string            `json:"type"`
		Notification notification.Item `json:"notification"`
	}{"notification.created", n})
	if e != nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sent := false
	for c := range h.clients[user] {
		select {
		case c.out <- b:
			sent = true
		default:
			h.removeLocked(user, c)
		}
	}
	return sent
}
func (h *Hub) removeLocked(user uuid.UUID, c *client) {
	if _, ok := h.clients[user][c]; !ok {
		return
	}
	delete(h.clients[user], c)
	if len(h.clients[user]) == 0 {
		delete(h.clients, user)
	}
	c.stop()
}
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for u, clients := range h.clients {
		for c := range clients {
			h.removeLocked(u, c)
		}
	}
}
func (h *Hub) Serve(w http.ResponseWriter, r *http.Request, u uuid.UUID) {
	check := func(r *http.Request) bool {
		vals := r.Header.Values("Origin")
		if len(vals) == 0 {
			return true
		}
		if len(vals) != 1 {
			return false
		}
		origin, err := url.Parse(vals[0])
		return h.origins[vals[0]] || (err == nil && (origin.Scheme == "https" || origin.Scheme == "http") &&
			origin.User == nil && origin.Path == "" && origin.RawQuery == "" && origin.Fragment == "" && strings.EqualFold(origin.Host, r.Host))
	}
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second, CheckOrigin: check, Subprotocols: []string{"adventure.v1"}}
	conn, e := upgrader.Upgrade(w, r, nil)
	if e != nil {
		return
	}
	c := &client{stop: func() { _ = conn.Close() }, out: make(chan []byte, 16)}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		conn.Close()
		return
	}
	if h.clients[u] == nil {
		h.clients[u] = make(map[*client]struct{})
	}
	h.clients[u][c] = struct{}{}
	h.mu.Unlock()
	defer func() { h.mu.Lock(); defer h.mu.Unlock(); h.removeLocked(u, c) }()
	ctx, cancel := context.WithTimeout(r.Context(), h.age)
	defer cancel()
	conn.SetReadLimit(1024)
	conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) })
	go func() {
		defer cancel()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	ping := time.NewTicker(25 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ping.C:
			if e := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); e != nil {
				return
			}
		case b := <-c.out:
			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if e := conn.WriteMessage(websocket.TextMessage, b); e != nil {
				return
			}
		}
	}
}

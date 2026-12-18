package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/VsemoGosi-Adventure/notifications/internal/httpapi"
	"github.com/VsemoGosi-Adventure/notifications/internal/localbroker"
	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

type result struct {
	Items []notification.Item `json:"items"`
	Next  *string             `json:"next_cursor"`
	Count int                 `json:"unread_count"`
}

func main() {
	base := flag.String("http", "http://127.0.0.1:18084", "loopback HTTP base")
	broker := flag.String("broker", "127.0.0.1:19092", "loopback broker")
	topic := flag.String("topic", "notifications.requested.v1", "topic")
	flag.Parse()
	if e := run(*base, *broker, *topic); e != nil {
		fmt.Fprintln(os.Stderr, "smoke:", e)
		os.Exit(1)
	}
}
func req(base, path, method, user string, want int, out any) error {
	req, e := http.NewRequest(method, base+path, nil)
	if e != nil {
		return e
	}
	if user != "" {
		req.Header.Set("X-User-ID", user)
	}
	res, e := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 1000))
		return fmt.Errorf("%s %s: wanted %d, got %d: %s", method, path, want, res.StatusCode, b)
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	return nil
}
func run(b, broker, topic string) error {
	if !strings.HasPrefix(b, "http://127.0.0.1:") || !strings.HasPrefix(broker, "127.0.0.1:") {
		return fmt.Errorf("smoke requires loopback targets")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	for {
		e := req(b, "/readyz", "GET", "", 200, nil)
		if e == nil {
			break
		}
		select {
		case <-ctx.Done():
			return e
		case <-time.After(300 * time.Millisecond):
		}
	}
	a, z := uuid.New(), uuid.New()
	p := httpapi.Base
	cmd := notification.Command{Schema: 1, Request: uuid.New(), User: a, Source: "events", Type: "nearby_event", Occurred: time.Now().UTC(), Title: "Smoke test", Body: "Synthetic local notification", Payload: json.RawMessage(fmt.Sprintf("{\"event_id\":\"%s\"}", uuid.New()))}
	if e := localbroker.Ensure(ctx, []string{broker}, topic); e != nil {
		return e
	}
	w := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, AllowAutoTopicCreation: true, RequiredAcks: kafka.RequireAll, Balancer: &kafka.Hash{}}
	defer w.Close()
	send := func(c notification.Command) error {
		v, e := json.Marshal(c)
		if e != nil {
			return e
		}
		return w.WriteMessages(ctx, kafka.Message{Key: []byte(a.String()), Value: v})
	}
	if e := req(b, p, "GET", "", 401, nil); e != nil {
		return e
	}
	if e := req(b, p, "GET", "bad-id", 401, nil); e != nil {
		return e
	}
	if e := req(b, p+"?cursor=bogus", "GET", a.String(), 400, nil); e != nil {
		return e
	}
	dial := func(uid string) (*websocket.Conn, error) {
		c, _, e := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(b, "http")+p+"/ws", http.Header{"X-User-Id": []string{uid}})
		return c, e
	}
	ws, e := dial(a.String())
	if e != nil {
		return e
	}
	defer ws.Close()
	ws2, e := dial(a.String())
	if e != nil {
		return e
	}
	defer ws2.Close()
	ok := func(c *websocket.Conn) (uuid.UUID, error) {
		c.SetReadDeadline(time.Now().Add(25 * time.Second))
		var msg struct {
			Type         string            `json:"type"`
			Notification notification.Item `json:"notification"`
		}
		if e := c.ReadJSON(&msg); e != nil {
			return uuid.Nil, e
		}
		if msg.Type != "notification.created" || msg.Notification.Title != cmd.Title || msg.Notification.ID == uuid.Nil {
			return uuid.Nil, fmt.Errorf("unexpected WS event")
		}
		return msg.Notification.ID, nil
	}
	if e = w.WriteMessages(ctx, kafka.Message{Key: []byte(a.String()), Value: []byte("{broken")}); e != nil {
		return e
	}
	if e = send(cmd); e != nil {
		return e
	}
	if e = send(cmd); e != nil {
		return e
	}
	conflict := cmd
	conflict.Body = "conflicting duplicate"
	if e = send(conflict); e != nil {
		return e
	}
	id, e := ok(ws)
	if e != nil {
		return e
	}
	id2, e := ok(ws2)
	if e != nil || id != id2 {
		return fmt.Errorf("second WS connection didn't receive same item: %v", e)
	}
	fmt.Println("Kafka/WS OK: malformed command skipped; two sockets received the saved notification")
	var x result
	if e = req(b, p, "GET", z.String(), 200, &x); e != nil || len(x.Items) != 0 {
		return fmt.Errorf("B inbox isolation: %v", e)
	}
	if e = req(b, p+"/unread-count", "GET", z.String(), 200, &x); e != nil || x.Count != 0 {
		return fmt.Errorf("B unread isolation: %v", e)
	}
	mark := p + "/" + id.String() + "/read"
	if e = req(b, mark, "PATCH", z.String(), 404, nil); e != nil {
		return e
	}
	if e = req(b, p+"/unread-count", "GET", a.String(), 200, &x); e != nil || x.Count != 1 {
		return fmt.Errorf("A should have one unread: %v", e)
	}
	var m1, m2 notification.Item
	if e = req(b, mark, "PATCH", a.String(), 200, &m1); e != nil {
		return e
	}
	if e = req(b, mark, "PATCH", a.String(), 200, &m2); e != nil {
		return e
	}
	if !m1.IsRead || m1.ReadAt == nil || m2.ReadAt == nil || !m1.ReadAt.Equal(*m2.ReadAt) {
		return fmt.Errorf("mark-read timestamps not idempotent")
	}
	if e = req(b, p+"/unread-count", "GET", a.String(), 200, &x); e != nil || x.Count != 0 {
		return fmt.Errorf("A should have no unread: %v", e)
	}
	ws.Close()
	w3, e := dial(a.String())
	if e != nil {
		return e
	}
	defer w3.Close()
	var sentinels int
	// Place a newer distinct message behind all repeats in the same partition.
	newer := cmd
	newer.Request = uuid.New()
	if e = send(newer); e != nil {
		return e
	}
	if _, e = ok(w3); e != nil {
		return e
	}
	if e = req(b, p+"?limit=1", "GET", a.String(), 200, &x); e != nil || len(x.Items) != 1 || x.Next == nil {
		return fmt.Errorf("first page missing cursor: %v", e)
	}
	cur := *x.Next
	third := cmd
	third.Request = uuid.New()
	if e = send(third); e != nil {
		return e
	}
	if _, e = ok(w3); e != nil {
		return e
	}
	if e = req(b, p+"?limit=2&cursor="+cur, "GET", a.String(), 200, &x); e != nil {
		return e
	}
	for _, i := range x.Items {
		if i.ID == id && i.Body == cmd.Body && i.IsRead {
			sentinels++
		}
	}
	if sentinels != 1 || len(x.Items) != 1 {
		return fmt.Errorf("first record changed or duplicate inserted / cursor unstable")
	}
	fmt.Println("REST OK: isolation, 404, unread 1→0, stable read time, deduplication and stable cursor after new insert")
	return nil
}

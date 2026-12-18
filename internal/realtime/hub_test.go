package realtime

import (
	"encoding/json"
	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"sync"
	"testing"
	"time"
)

func TestSlowClientEvictedWithoutBlockingOthers(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	h := New(time.Minute, nil)
	slow, fast, other := make(chan []byte, 1), make(chan []byte, 2), make(chan []byte, 1)
	slow <- nil
	dropped := make(chan struct{})
	c := &client{stop: func() { close(dropped) }, out: slow}
	h.clients[a] = map[*client]struct{}{c: {}, {stop: func() {}, out: fast}: {}}
	h.clients[b] = map[*client]struct{}{{stop: func() {}, out: other}: {}}
	item := notification.Item{ID: uuid.New(), Payload: json.RawMessage("{}")}
	if !h.Publish(a, item) {
		t.Fatal("healthy connection missed event")
	}
	select {
	case <-dropped:
	default:
		t.Fatal("full connection didn't close")
	}
	select {
	case <-other:
		t.Fatal("other user received event")
	default:
	}
	select {
	case <-fast:
	default:
		t.Fatal("fast connection received nothing")
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); h.Publish(a, item) }()
	}
	h.Close()
	wg.Wait()
}

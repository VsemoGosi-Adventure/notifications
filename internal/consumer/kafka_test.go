package consumer

import (
	"context"
	"errors"
	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/VsemoGosi-Adventure/notifications/internal/store"
	"github.com/segmentio/kafka-go"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type queue struct {
	mu      sync.Mutex
	list    []kafka.Message
	commits []int64
	cancel  func()
}

func (q *queue) FetchMessage(ctx context.Context) (kafka.Message, error) {
	q.mu.Lock()
	if len(q.list) > 0 {
		m := q.list[0]
		q.list = q.list[1:]
		q.mu.Unlock()
		return m, nil
	}
	q.mu.Unlock()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}
func (q *queue) CommitMessages(_ context.Context, m ...kafka.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.commits = append(q.commits, m[0].Offset)
	if m[0].Offset == 2 {
		q.cancel()
	}
	return nil
}

type broken struct {
	q     *queue
	calls int
	t     *testing.T
}

func (s *broken) Insert(_ context.Context, _ notification.Command, _ [32]byte) (notification.Item, store.InsertResult, error) {
	s.calls++
	if s.calls < 2 {
		if len(s.q.commits) != 1 {
			s.t.Error("valid record acknowledged before DB")
		}
		return notification.Item{}, 0, errors.New("temporary")
	}
	return notification.Item{}, store.Inserted, nil
}
func TestCommitAfterRetry(t *testing.T) {
	u := "f59e5f88-8dc0-4bfc-b323-d45e69d9d816"
	c := `{"schema_version":1,"request_id":"66bbf3d9-f4de-4566-aeca-5c6125790fa4","recipient_user_id":"` + u + `","source":"events","type":"nearby_event","occurred_at":"2026-12-17T15:00:00Z","title":"t","body":"b","payload":{"event_id":"29396560-6b69-40e5-86b4-48b3828a3712"}}`
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	q := &queue{list: []kafka.Message{{Offset: 1, Value: []byte("{")}, {Offset: 2, Key: []byte(u), Value: []byte(c)}}, cancel: cancel}
	s := &broken{q: q, t: t}
	Worker{Reader: q, Store: s, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}.Run(ctx)
	if s.calls != 2 || len(q.commits) != 2 || q.commits[0] != 1 || q.commits[1] != 2 {
		t.Fatalf("calls=%d commits=%v", s.calls, q.commits)
	}
}

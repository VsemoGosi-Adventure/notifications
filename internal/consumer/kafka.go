package consumer

import (
	"context"
	"log/slog"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/VsemoGosi-Adventure/notifications/internal/store"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type Inbox interface {
	Insert(context.Context, notification.Command, [32]byte) (notification.Item, store.InsertResult, error)
}
type Publisher interface {
	Publish(uuid.UUID, notification.Item) bool
}
type Reader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}
type Worker struct {
	Reader Reader
	Store  Inbox
	Hub    Publisher
	Log    *slog.Logger
}

func retry(ctx context.Context, f func() error, onErr func()) bool {
	for d := 200 * time.Millisecond; ctx.Err() == nil; d = min(d*2, 8*time.Second) {
		if f() == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		onErr()
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-t.C:
		}
	}
	return false
}
func (w Worker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		var m kafka.Message
		if !retry(ctx, func() error { var e error; m, e = w.Reader.FetchMessage(ctx); return e }, func() { w.Log.Warn("Kafka fetch failed") }) {
			return
		}
		log := w.Log.With("topic", m.Topic, "partition", m.Partition, "offset", m.Offset)
		c, h, e := notification.Decode(m.Value, m.Key)
		if e != nil {
			log.Warn("invalid command", "reason", e.Error())
		} else {
			var n notification.Item
			var result store.InsertResult
			if !retry(ctx, func() error {
				op, done := context.WithTimeout(ctx, 5*time.Second)
				defer done()
				var e error
				n, result, e = w.Store.Insert(op, c, h)
				return e
			}, func() { log.Warn("database write failed; offset uncommitted") }) {
				return
			}
			switch result {
			case store.Inserted:
				if w.Hub != nil {
					w.Hub.Publish(c.User, n)
				}
			case store.Conflict:
				log.Warn("conflicting duplicate", "source", c.Source, "request_id", c.Request.String())
			}
		}
		if !retry(ctx, func() error {
			op, done := context.WithTimeout(ctx, 5*time.Second)
			defer done()
			return w.Reader.CommitMessages(op, m)
		}, func() { log.Warn("Kafka offset commit failed") }) {
			return
		}
	}
}

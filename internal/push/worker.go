package push

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Hub interface {
	Publish(uuid.UUID, notification.Item) bool
}
type Worker struct {
	Repo         Repository
	Hub          Hub
	Expo         Expo
	Enabled      bool
	Log          *slog.Logger
	ReceiptDelay time.Duration
}

func (w Worker) DispatchOnce(ctx context.Context) error {
	op, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	d, e := w.Repo.takeDispatch(op)
	if e != nil {
		return e
	}
	sent := w.Hub != nil && w.Hub.Publish(d.User, d.N)
	return w.Repo.finishDispatch(op, d, w.Enabled && !sent)
}
func backoff(attempt int) time.Duration {
	d := time.Second * time.Duration(1<<min(max(attempt, 1), 8))
	return d + time.Duration(rand.Int64N(int64(d/4)))
}

const receiptMaxAge = 23 * time.Hour

func (w Worker) PushOnce(ctx context.Context) error {
	if !w.Enabled {
		return pgx.ErrNoRows
	}
	op, done := context.WithTimeout(ctx, 18*time.Second)
	defer done()
	j, e := w.Repo.claim(op)
	if e != nil {
		return e
	}
	token, gen, e := w.Repo.current(op, j)
	r := outcome{gen: j.Generation}
	if errors.Is(e, pgx.ErrNoRows) {
		r.status = "cancelled"
		r.reason = "registration_inactive"
		return w.Repo.finish(op, j, r)
	}
	if e != nil {
		return e
	}
	if j.Status == "receipt" {
		if j.AcceptedAt == nil || time.Since(*j.AcceptedAt) >= receiptMaxAge {
			r.status = "failed"
			r.reason = "receipt_expired"
			return w.Repo.finish(op, j, r)
		}
		res := w.Expo.receipt(op, j.Ticket)
		r.reason = res.reason
		switch {
		case res.reason == "":
			r.status = "done"
		case res.retry:
			r.status = "receipt"
			r.after = max(time.Minute, backoff(j.ReceiptAttempts))
		default:
			r.status = "failed"
			r.disable = res.reason == "device_not_registered"
		}
	} else {
		r.gen = gen
		if j.SendAttempts > 6 {
			r.status = "failed"
			r.reason = "send_attempts_exhausted"
			return w.Repo.finish(op, j, r)
		}
		data := map[string]string{"notification_id": j.ID.String(), "type": j.Type}
		var p map[string]string
		if e = json.Unmarshal(j.Payload, &p); e != nil {
			r.status = "failed"
			r.reason = "invalid_payload"
			return w.Repo.finish(op, j, r)
		}
		data["event_id"] = p["event_id"]
		if j.Type == "chat_message" {
			data["message_id"] = p["message_id"]
		}
		res := w.Expo.send(op, message{To: token, Title: j.Title, Body: j.Body, Data: data})
		r.reason = res.reason
		switch {
		case res.reason == "":
			r.status = "receipt"
			r.ticket = res.ticket
			r.after = w.ReceiptDelay
			if r.after <= 0 {
				r.after = 15 * time.Minute
			}
		case res.retry && j.SendAttempts < 6:
			r.status = "send"
			r.after = backoff(j.SendAttempts)
		default:
			r.status = "failed"
			r.disable = res.reason == "device_not_registered"
		}
	}
	return w.Repo.finish(op, j, r)
}
func (w Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		e := w.DispatchOnce(ctx)
		if e != nil && !errors.Is(e, pgx.ErrNoRows) && ctx.Err() == nil {
			w.Log.Warn("dispatch operation failed")
		}
		e = w.PushOnce(ctx)
		if e != nil && !errors.Is(e, pgx.ErrNoRows) && ctx.Err() == nil {
			w.Log.Warn("push operation failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

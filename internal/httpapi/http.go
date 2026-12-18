package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
)

const Base = "/api/v1/notifications"

type Inbox interface {
	List(context.Context, uuid.UUID, int, string, bool) ([]notification.Item, *string, error)
	Count(context.Context, uuid.UUID) (int64, error)
	Mark(context.Context, uuid.UUID, uuid.UUID) (notification.Item, error)
	Ready(context.Context) error
}
type Socket interface {
	Serve(http.ResponseWriter, *http.Request, uuid.UUID)
}
type API struct {
	Store Inbox
	Hub   Socket
	Log   *slog.Logger
}

func out(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func bad(w http.ResponseWriter, status int, code, msg string) {
	out(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}
func (a API) serveErr(w http.ResponseWriter, e error) {
	switch {
	case errors.Is(e, notification.NotFound):
		bad(w, 404, "not_found", "Notification not found")
	case errors.Is(e, notification.BadCursor):
		bad(w, 400, "invalid_cursor", "Invalid cursor")
	default:
		if a.Log != nil {
			a.Log.Warn("inbox operation failed")
		}
		bad(w, 500, "internal_error", "Internal error")
	}
}
func auth(next func(http.ResponseWriter, *http.Request, uuid.UUID)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vals := r.Header.Values("X-User-ID")
		if len(vals) != 1 {
			bad(w, 401, "unauthorized", "Authentication required")
			return
		}
		u, e := notification.ParseUUID(vals[0])
		if e != nil {
			bad(w, 401, "unauthorized", "Authentication required")
			return
		}
		next(w, r, u)
	}
}
func limited(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 5*time.Second)
}
func (a API) Routes() *http.ServeMux {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { out(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, done := context.WithTimeout(r.Context(), time.Second)
		defer done()
		if e := a.Store.Ready(ctx); e != nil {
			bad(w, 503, "not_ready", "Not ready")
			return
		}
		out(w, 200, map[string]string{"status": "ready"})
	})
	m.HandleFunc("GET "+Base, auth(a.list))
	m.HandleFunc("GET "+Base+"/unread-count", auth(func(w http.ResponseWriter, r *http.Request, u uuid.UUID) {
		ctx, done := limited(r)
		defer done()
		n, e := a.Store.Count(ctx, u)
		if e != nil {
			a.serveErr(w, e)
			return
		}
		out(w, 200, map[string]int64{"unread_count": n})
	}))
	m.HandleFunc("PATCH "+Base+"/{id}/read", auth(func(w http.ResponseWriter, r *http.Request, u uuid.UUID) {
		id, e := notification.ParseUUID(r.PathValue("id"))
		if e != nil || r.ContentLength != 0 {
			bad(w, 400, "invalid_request", "Expected UUID and empty body")
			return
		}
		ctx, done := limited(r)
		defer done()
		n, e := a.Store.Mark(ctx, u, id)
		if e != nil {
			a.serveErr(w, e)
			return
		}
		out(w, 200, n)
	}))
	m.HandleFunc("GET "+Base+"/ws", auth(a.Hub.Serve))
	return m
}
func (a API) list(w http.ResponseWriter, r *http.Request, u uuid.UUID) {
	q, qe := url.ParseQuery(r.URL.RawQuery)
	var e error
	limit := 20
	unread := false
	invalid := func() { bad(w, 400, "invalid_request", "Invalid query parameters") }
	if qe != nil {
		invalid()
		return
	}
	if v, ok := q["limit"]; ok {
		if len(v) != 1 {
			invalid()
			return
		}
		limit, e = strconv.Atoi(v[0])
		if e != nil || limit < 1 || limit > 100 {
			invalid()
			return
		}
	}
	if v, ok := q["unread_only"]; ok {
		if len(v) != 1 || v[0] != "true" && v[0] != "false" {
			invalid()
			return
		}
		unread = v[0] == "true"
	}
	if v, ok := q["cursor"]; ok && (len(v) != 1 || v[0] == "") {
		bad(w, 400, "invalid_cursor", "Invalid cursor")
		return
	}
	ctx, done := limited(r)
	defer done()
	n, c, e := a.Store.List(ctx, u, limit, q.Get("cursor"), unread)
	if e != nil {
		a.serveErr(w, e)
		return
	}
	if n == nil {
		n = []notification.Item{}
	}
	out(w, 200, map[string]any{"items": n, "next_cursor": c})
}

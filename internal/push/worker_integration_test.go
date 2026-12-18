//go:build integration

package push

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/VsemoGosi-Adventure/notifications/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type online bool

func (h online) Publish(uuid.UUID, notification.Item) bool { return bool(h) }
func TestExpoWorkflowLocal(t *testing.T) {
	dsn := os.Getenv("NOTIFY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("NOTIFY_TEST_DATABASE_URL required for loopback Postgres")
	}
	cfg, e := pgxpool.ParseConfig(dsn)
	if e != nil || cfg.ConnConfig.Host != "127.0.0.1" {
		t.Fatal("integration test must use isolated loopback PostgreSQL")
	}
	ctx, done := context.WithTimeout(context.Background(), 25*time.Second)
	defer done()
	admin, e := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if e != nil {
		t.Fatal(e)
	}
	defer admin.Close(context.Background())
	name := "adventure_notifications_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	quoted := pgx.Identifier{name}.Sanitize()
	if _, e = admin.Exec(ctx, "CREATE DATABASE "+quoted); e != nil {
		t.Fatal(e)
	}
	defer func() {
		drop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := admin.Exec(drop, "DROP DATABASE "+quoted); e != nil {
			t.Error(e)
		}
	}()
	cfg.ConnConfig.Database = name
	u, e := url.Parse(dsn)
	if e != nil || u.Hostname() != "127.0.0.1" {
		t.Fatal("DSN must be a loopback URL")
	}
	u.Path = "/" + name
	if e = store.Migrate(ctx, u.String()); e != nil {
		t.Fatal(e)
	}
	pool, e := pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer pool.Close()
	repo := Repository{pool}
	inbox := store.Store{Pool: pool}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, e := pool.Exec(ctx, q, args...); e != nil {
			t.Fatal(e)
		}
	}
	// Local-only isolated test database. Leave other rows untouched.
	var sends, receipts atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/--/api/v2/push/send":
			var m message
			if e := json.NewDecoder(r.Body).Decode(&m); e != nil || m.Data["notification_id"] == "" || m.Data["event_id"] == "" || m.Data["type"] != "nearby_event" {
				t.Error("wrong test push payload")
			}
			count := sends.Add(1)
			if count == 1 {
				w.WriteHeader(429)
				return
			}
			if count == 2 {
				w.WriteHeader(503)
				return
			}
			if count == 3 && m.To != "ExpoPushToken[first]" {
				t.Error("unexpected first registration")
			}
			if count == 4 && m.To != "ExpoPushToken[replacement]" {
				t.Error("replacement token not used")
			}
			fmt.Fprintf(w, `{"data":{"status":"ok","id":"ticket-%d"}}`, count)
		case "/--/api/v2/push/getReceipts":
			var v map[string][]string
			if e := json.NewDecoder(r.Body).Decode(&v); e != nil || len(v["ids"]) != 1 {
				t.Error("wrong receipt payload")
				w.WriteHeader(400)
				return
			}
			id := v["ids"][0]
			count := receipts.Add(1)
			if count == 1 {
				fmt.Fprint(w, `{"data":{}}`)
				return
			}
			if count == 2 {
				fmt.Fprintf(w, `{"data":{"%s":{"status":"ok"}}}`, id)
				return
			}
			fmt.Fprintf(w, `{"data":{"%s":{"status":"error","details":{"error":"DeviceNotRegistered"}}}}`, id)
		default:
			t.Error("unexpected test provider route")
			w.WriteHeader(404)
		}
	}))
	defer mock.Close()
	worker := Worker{Repo: repo, Hub: online(false), Enabled: true, Expo: Expo{BaseURL: mock.URL, Client: mock.Client()}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	a, b, ia, ib := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	check(repo.Register(ctx, a, ia, "ios", "ExpoPushToken[first]"))
	if e = repo.Register(ctx, b, ib, "android", "ExpoPushToken[first]"); !errors.Is(e, TokenConflict) {
		t.Fatal("failed to prevent cross-owner token collision", e)
	}
	if e = repo.Register(ctx, a, ia, "ios", "secret"); !errors.Is(e, InvalidDevice) {
		t.Fatal("accepted invalid token", e)
	}
	create := func() (uuid.UUID, notification.Command, [32]byte) {
		c := notification.Command{Schema: 1, Request: uuid.New(), User: a, Source: "events", Type: "nearby_event", Occurred: time.Now().UTC(), Title: "Test", Body: "Synthetic", Payload: json.RawMessage(fmt.Sprintf("{\"event_id\":\"%s\"}", uuid.New()))}
		h := [32]byte{9}
		n, res, e := inbox.Insert(ctx, c, h)
		if e != nil || res != store.Inserted {
			t.Fatal("inbox insert", res, e)
		}
		return n.ID, c, h
	}
	status := func(id uuid.UUID, want string, sa, ra int) {
		t.Helper()
		var st string
		var s, n int
		if e := pool.QueryRow(ctx, "SELECT status,send_attempts,receipt_attempts FROM notify.push_jobs WHERE notification_id=$1", id).Scan(&st, &s, &n); e != nil || st != want || s != sa || n != ra {
			t.Fatalf("status %s/%d/%d; want %s/%d/%d: %v", st, s, n, want, sa, ra, e)
		}
	}
	due := func(id uuid.UUID) { exec("UPDATE notify.push_jobs SET next_at=now() WHERE notification_id=$1", id) }
	noJobs := func(id uuid.UUID) {
		var n int
		check(pool.QueryRow(ctx, "SELECT count(*) FROM notify.push_jobs WHERE notification_id=$1", id).Scan(&n))
		if n != 0 {
			t.Fatal("unexpected push job")
		}
	}
	id, c, h := create()
	_, res, e := inbox.Insert(ctx, c, h)
	if e != nil || res != store.Duplicate {
		t.Fatal("duplicate not deduplicated", e)
	}
	check(worker.DispatchOnce(ctx))
	status(id, "send", 0, 0)
	check(worker.PushOnce(ctx))
	status(id, "send", 1, 0) // 429
	due(id)
	check(worker.PushOnce(ctx))
	status(id, "send", 2, 0) // 503
	due(id)
	check(worker.PushOnce(ctx))
	status(id, "receipt", 3, 0)
	due(id)
	check(worker.PushOnce(ctx))
	status(id, "receipt", 3, 1) // not ready
	due(id)
	check(worker.PushOnce(ctx))
	status(id, "done", 3, 2)
	if sends.Load() != 3 {
		t.Fatal("push was resent while polling receipt")
	}
	id, _, _ = create()
	worker.Hub = online(true)
	check(worker.DispatchOnce(ctx))
	noJobs(id)
	worker.Hub = online(false)
	id, _, _ = create()
	check(worker.DispatchOnce(ctx))
	old, e := repo.claim(ctx)
	check(e)
	exec("UPDATE notify.push_jobs SET lease_until=now()-interval '1 second' WHERE notification_id=$1", id)
	check(repo.Register(ctx, a, ia, "ios", "ExpoPushToken[replacement]"))
	check(worker.PushOnce(ctx))
	status(id, "receipt", 2, 0)
	check(repo.finish(ctx, old, outcome{status: "failed", gen: old.Generation}))
	status(id, "receipt", 2, 0) // stale result cannot override recovered job
	due(id)
	check(worker.PushOnce(ctx))
	status(id, "failed", 2, 1)
	var active bool
	check(pool.QueryRow(ctx, "SELECT active FROM notify.devices WHERE user_id=$1 AND installation_id=$2", a, ia).Scan(&active))
	if active {
		t.Fatal("invalid device still active")
	}
	check(repo.Register(ctx, a, ia, "ios", "ExponentPushToken[new]"))
	id, _, _ = create()
	check(worker.DispatchOnce(ctx))
	check(repo.Revoke(ctx, b, ia)) // other user cannot revoke
	check(pool.QueryRow(ctx, "SELECT active FROM notify.devices WHERE user_id=$1 AND installation_id=$2", a, ia).Scan(&active))
	if !active {
		t.Fatal("wrong owner disabled device")
	}
	check(repo.Revoke(ctx, a, ia))
	check(repo.Revoke(ctx, a, ia))
	check(worker.PushOnce(ctx))
	status(id, "cancelled", 1, 0)
	id, _, _ = create()
	worker.Enabled = false
	check(worker.DispatchOnce(ctx))
	noJobs(id)
	if e := worker.PushOnce(ctx); !errors.Is(e, pgx.ErrNoRows) {
		t.Fatal("disabled worker should skip", e)
	}
	if sends.Load() != 4 || receipts.Load() != 3 {
		t.Fatal("unexpected network activity", sends.Load(), receipts.Load())
	}
}
func TestProviderErrorDoesNotEchoSecrets(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(400); fmt.Fprint(w, "sensitive-token") }))
	defer server.Close()
	res := (Expo{BaseURL: server.URL, Client: server.Client()}).send(context.Background(), message{To: "sensitive-token"})
	if res.reason == "sensitive-token" || strings.Contains(res.reason, "sensitive") {
		t.Fatal("provider secret echoed")
	}
}

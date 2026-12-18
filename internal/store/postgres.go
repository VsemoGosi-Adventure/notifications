package store

import (
	"bytes"
	"context"
	"database/sql"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io/fs"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct{ Pool *pgxpool.Pool }

func Migrate(ctx context.Context, dsn string) error {
	db, e := sql.Open("pgx", dsn)
	if e != nil {
		return e
	}
	defer db.Close()
	p, e := goose.NewProvider(goose.DialectPostgres, db, mustMigrations())
	if e != nil {
		return e
	}
	_, e = p.Up(ctx)
	return e
}

const columns = "id,type,title,body,payload,is_read,read_at,created_at"

type scanner interface{ Scan(...any) error }

func scan(r scanner) (n notification.Item, e error) {
	e = r.Scan(&n.ID, &n.Type, &n.Title, &n.Body, &n.Payload, &n.IsRead, &n.ReadAt, &n.CreatedAt)
	if e == nil {
		n.CreatedAt = n.CreatedAt.UTC()
		if n.ReadAt != nil {
			t := n.ReadAt.UTC()
			n.ReadAt = &t
		}
	}
	return
}

type InsertResult int

const (
	Inserted InsertResult = iota
	Duplicate
	Conflict
)

func (s Store) Insert(ctx context.Context, c notification.Command, h [32]byte) (n notification.Item, result InsertResult, e error) {
	tx, e := s.Pool.Begin(ctx)
	if e != nil {
		return n, result, e
	}
	defer tx.Rollback(ctx)
	n, e = scan(tx.QueryRow(ctx, `INSERT INTO notify.notifications(id,user_id,type,title,body,payload,source,request_id,request_hash,occurred_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
 ON CONFLICT(source,request_id) WHERE source IS NOT NULL AND request_id IS NOT NULL DO NOTHING RETURNING `+columns,
		uuid.New(), c.User, c.Type, c.Title, c.Body, c.Payload, c.Source, c.Request, h[:], c.Occurred))
	if errors.Is(e, pgx.ErrNoRows) {
		var old []byte
		e = tx.QueryRow(ctx, "SELECT request_hash FROM notify.notifications WHERE source=$1 AND request_id=$2", c.Source, c.Request).Scan(&old)
		if e != nil {
			return n, result, e
		}
		result = Duplicate
		if !bytes.Equal(h[:], old) {
			result = Conflict
		}
	} else if e != nil {
		return n, result, e
	}
	if result == Inserted {
		if _, e = tx.Exec(ctx, "INSERT INTO notify.dispatch_jobs(notification_id) VALUES($1)", n.ID); e != nil {
			return n, result, e
		}
	}
	e = tx.Commit(ctx)
	return
}

type cursor struct {
	Time time.Time
	ID   uuid.UUID
}

func decodeCursor(c string) (cursor, error) {
	var p cursor
	if len(c) > 200 {
		return p, notification.BadCursor
	}
	b, e := base64.RawURLEncoding.Strict().DecodeString(c)
	if e != nil {
		return p, notification.BadCursor
	}
	if e = json.Unmarshal(b, &p); e != nil || p.ID == uuid.Nil || p.Time.IsZero() {
		return p, notification.BadCursor
	}
	return p, nil
}
func (s Store) List(ctx context.Context, u uuid.UUID, limit int, raw string, unread bool) ([]notification.Item, *string, error) {
	var at *time.Time
	var id *uuid.UUID
	if raw != "" {
		p, e := decodeCursor(raw)
		if e != nil {
			return nil, nil, e
		}
		at = &p.Time
		id = &p.ID
	}
	rows, e := s.Pool.Query(ctx, `SELECT `+columns+` FROM notify.notifications WHERE user_id=$1
 AND (NOT $2::boolean OR NOT is_read) AND ($3::timestamptz IS NULL OR (created_at,id)<($3,$4::uuid))
 ORDER BY created_at DESC,id DESC LIMIT $5`, u, unread, at, id, limit+1)
	if e != nil {
		return nil, nil, e
	}
	defer rows.Close()
	items := make([]notification.Item, 0, limit)
	for rows.Next() {
		n, e := scan(rows)
		if e != nil {
			return nil, nil, e
		}
		items = append(items, n)
	}
	if e = rows.Err(); e != nil {
		return nil, nil, e
	}
	if len(items) <= limit {
		return items, nil, nil
	}
	items = items[:limit]
	last := items[limit-1]
	b, e := json.Marshal(cursor{last.CreatedAt, last.ID})
	if e != nil {
		return nil, nil, e
	}
	v := base64.RawURLEncoding.EncodeToString(b)
	return items, &v, nil
}
func (s Store) Count(ctx context.Context, u uuid.UUID) (int64, error) {
	var n int64
	e := s.Pool.QueryRow(ctx, "SELECT count(*) FROM notify.notifications WHERE user_id=$1 AND is_read=false", u).Scan(&n)
	return n, e
}
func (s Store) Mark(ctx context.Context, u, id uuid.UUID) (notification.Item, error) {
	n, e := scan(s.Pool.QueryRow(ctx, "UPDATE notify.notifications SET is_read=true, read_at=COALESCE(read_at,now()) WHERE user_id=$1 AND id=$2 RETURNING "+columns, u, id))
	if errors.Is(e, pgx.ErrNoRows) {
		e = notification.NotFound
	}
	return n, e
}
func (s Store) Ready(ctx context.Context) error { return s.Pool.Ping(ctx) }
func mustMigrations() fs.FS {
	f, e := fs.Sub(migrations, "migrations")
	if e != nil {
		panic(e)
	}
	return f
}

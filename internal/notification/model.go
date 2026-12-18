package notification

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const MaxBody = 16 * 1024

var NotFound = errors.New("notification not found")
var BadCursor = errors.New("invalid cursor")

type Item struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	Title     string          `json:"title"`
	Body      string          `json:"body"`
	Payload   json.RawMessage `json:"payload"`
	IsRead    bool            `json:"is_read"`
	ReadAt    *time.Time      `json:"read_at"`
	CreatedAt time.Time       `json:"created_at"`
}
type Command struct {
	Schema   int             `json:"schema_version"`
	Request  uuid.UUID       `json:"request_id"`
	User     uuid.UUID       `json:"recipient_user_id"`
	Source   string          `json:"source"`
	Type     string          `json:"type"`
	Occurred time.Time       `json:"occurred_at"`
	Title    string          `json:"title"`
	Body     string          `json:"body"`
	Payload  json.RawMessage `json:"payload"`
}

func ParseUUID(s string) (uuid.UUID, error) {
	id, e := uuid.Parse(s)
	if e != nil || len(s) != 36 || id == uuid.Nil {
		return uuid.Nil, errors.New("invalid UUID")
	}
	return id, nil
}
func Decode(raw, key []byte) (Command, [32]byte, error) {
	var c Command
	var z [32]byte
	if len(raw) == 0 || len(raw) > MaxBody || !utf8.Valid(raw) {
		return c, z, errors.New("invalid command size or encoding")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if e := d.Decode(&c); e != nil {
		return c, z, errors.New("invalid command JSON")
	}
	if e := d.Decode(new(any)); e != io.EOF {
		return c, z, errors.New("expected exactly one JSON document")
	}
	k, e := ParseUUID(string(key))
	if e != nil || k != c.User || c.Request == uuid.Nil || c.Schema != 1 || c.Occurred.IsZero() {
		return c, z, errors.New("invalid key, ID, schema or time")
	}
	c.Occurred = c.Occurred.UTC()
	c.Title = strings.TrimSpace(c.Title)
	c.Body = strings.TrimSpace(c.Body)
	if c.Title == "" || c.Body == "" || utf8.RuneCountInString(c.Title) > 120 || utf8.RuneCountInString(c.Body) > 500 {
		return c, z, errors.New("invalid title or body")
	}
	var p map[string]json.RawMessage
	if e = json.Unmarshal(c.Payload, &p); e != nil || p == nil {
		return c, z, errors.New("invalid payload object")
	}
	out := map[string]string{}
	field := func(name string) error {
		var val string
		if e := json.Unmarshal(p[name], &val); e != nil {
			return fmt.Errorf("invalid %s", name)
		}
		id, e := ParseUUID(val)
		if e != nil {
			return fmt.Errorf("invalid %s", name)
		}
		out[name] = id.String()
		return nil
	}
	if e = field("event_id"); e != nil {
		return c, z, e
	}
	switch c.Type {
	case "nearby_event", "nearby_ping", "event_reminder":
		if c.Source != "events" {
			return c, z, errors.New("invalid source")
		}
		if c.Type == "nearby_ping" {
			if e = field("ping_id"); e != nil {
				return c, z, e
			}
		}
		if c.Type == "event_reminder" {
			var v string
			if e = json.Unmarshal(p["starts_at"], &v); e != nil {
				return c, z, errors.New("invalid starts_at")
			}
			t, e := time.Parse(time.RFC3339, v)
			if e != nil || t.IsZero() {
				return c, z, errors.New("invalid starts_at")
			}
			out["starts_at"] = t.UTC().Format(time.RFC3339Nano)
		}
	case "chat_message":
		if c.Source != "chat" {
			return c, z, errors.New("invalid source")
		}
		if e = field("message_id"); e != nil {
			return c, z, e
		}
	default:
		return c, z, errors.New("unknown type")
	}
	c.Payload, e = json.Marshal(out)
	if e != nil {
		return c, z, e
	}
	b, e := json.Marshal(c)
	if e != nil {
		return c, z, e
	}
	if c.Type == "chat_message" {
		c.Title = "Новое сообщение"
		c.Body = "В чате встречи появилось новое сообщение."
	}
	return c, sha256.Sum256(b), nil
}

package notification

import (
	"encoding/json"
	"strings"
	"testing"
)

const u = "f59e5f88-8dc0-4bfc-b323-d45e69d9d816"
const f = "29396560-6b69-40e5-86b4-48b3828a3712"

func fixture(typ, source, payload string) []byte {
	return []byte(`{"schema_version":1,"request_id":"66bbf3d9-f4de-4566-aeca-5c6125790fa4","recipient_user_id":"` + u + `","source":"` + source + `","type":"` + typ + `","occurred_at":"2026-12-17T15:00:00Z","title":"тест","body":"тело","payload":` + payload + "}")
}
func TestDecodeTypes(t *testing.T) {
	for typ, spec := range map[string][2]string{
		"nearby_event":   {"events", ""},
		"nearby_ping":    {"events", `,"ping_id":"` + f + `"`},
		"event_reminder": {"events", `,"starts_at":"2026-12-17T15:00:00+02:00"`},
		"chat_message":   {"chat", `,"message_id":"` + f + `","private":"should disappear"`},
	} {
		t.Run(typ, func(t *testing.T) {
			c, _, e := Decode(fixture(typ, spec[0], `{"event_id":"`+f+`"`+spec[1]+"}"), []byte(u))
			if e != nil {
				t.Fatal(e)
			}
			if c.Type != typ || !json.Valid(c.Payload) || strings.Contains(string(c.Payload), "private") {
				t.Fatalf("bad normalized payload %s", c.Payload)
			}
			if typ == "event_reminder" && !strings.Contains(string(c.Payload), "13:00:00Z") {
				t.Fatal("starts_at not normalized")
			}
		})
	}
}
func TestCanonicalAndInvalid(t *testing.T) {
	first := string(fixture("nearby_event", "events", `{"event_id":"`+f+`","other":1}`))
	second := strings.Replace(first, `"event_id":"`+f+`","other":1`, `"other":99, "event_id":"`+f+`"`, 1)
	second = strings.Replace(second, "15:00:00Z", "16:00:00+01:00", 1)
	_, a, e := Decode([]byte(first), []byte(u))
	if e != nil {
		t.Fatal(e)
	}
	_, b, e := Decode([]byte(second), []byte(u))
	if e != nil || a != b {
		t.Fatal("unstable hash", e)
	}
	for _, v := range []string{"{", first + " {}", strings.Repeat("x", MaxBody+1), strings.Replace(first, "version\":1", "version\":2", 1), strings.Replace(first, f, "bad", 1), strings.Replace(first, "nearby_event", "unknown", 1), strings.Replace(first, "\"тест\"", "\"  \"", 1)} {
		if _, _, e := Decode([]byte(v), []byte(u)); e == nil {
			t.Errorf("accepted invalid command")
		}
	}
	if _, _, e := Decode([]byte(first), []byte(f)); e == nil {
		t.Fatal("accepted incorrect key")
	}
}

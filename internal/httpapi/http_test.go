package httpapi

import (
	"context"
	"errors"
	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/VsemoGosi-Adventure/notifications/internal/push"
	"github.com/google/uuid"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type fixture struct {
	owner, id uuid.UUID
	ready     bool
}

func (f fixture) List(_ context.Context, u uuid.UUID, limit int, c string, b bool) ([]notification.Item, *string, error) {
	if c == "broken" {
		return nil, nil, notification.BadCursor
	}
	if f.owner == u {
		return []notification.Item{{ID: f.id}}, nil, nil
	}
	return nil, nil, nil
}
func (f fixture) Count(_ context.Context, u uuid.UUID) (int64, error) {
	if f.owner == u {
		return 1, nil
	}
	return 0, nil
}
func (f fixture) Mark(_ context.Context, u, id uuid.UUID) (notification.Item, error) {
	if u != f.owner || id != f.id {
		return notification.Item{}, notification.NotFound
	}
	return notification.Item{ID: id, IsRead: true}, nil
}
func (f fixture) Ready(context.Context) error {
	if !f.ready {
		return errors.New("db down")
	}
	return nil
}
func (f fixture) Serve(w http.ResponseWriter, _ *http.Request, _ uuid.UUID) { w.WriteHeader(101) }
func TestRoutes(t *testing.T) {
	a, b, id := uuid.New(), uuid.New(), uuid.New()
	f := fixture{a, id, false}
	api := API{Store: f, Hub: f}
	m := api.Routes()
	for _, v := range []struct {
		method, path, user, contains string
		status                       int
	}{
		{"GET", "/healthz", "", "ok", 200}, {"GET", "/readyz", "", "not_ready", 503},
		{"GET", Base, "", "unauthorized", 401}, {"GET", Base, "wrong", "unauthorized", 401}, {"GET", Base + "/ws", "", "unauthorized", 401},
		{"GET", Base, a.String(), id.String(), 200}, {"GET", Base, b.String(), `"items":[]`, 200},
		{"GET", Base + "?limit=101", a.String(), "invalid_request", 400}, {"GET", Base + "?unread_only=1", a.String(), "invalid_request", 400},
		{"GET", Base + "?cursor=", a.String(), "invalid_cursor", 400}, {"GET", Base + "?cursor=broken", a.String(), "invalid_cursor", 400},
		{"PATCH", Base + "/wrong/read", a.String(), "invalid_request", 400}, {"PATCH", Base + "/" + id.String() + "/read", b.String(), "not_found", 404},
		{"PATCH", Base + "/" + id.String() + "/read", a.String(), `"is_read":true`, 200}, {"GET", Base + "/unread-count", b.String(), `"unread_count":0`, 200},
	} {
		r := httptest.NewRequest(v.method, v.path, nil)
		if v.user != "" {
			r.Header.Set("X-User-Id", v.user)
		}
		w := httptest.NewRecorder()
		m.ServeHTTP(w, r)
		if w.Code != v.status || !strings.Contains(w.Body.String(), v.contains) {
			t.Errorf("%s %s: %d %s", v.method, v.path, w.Code, w.Body.String())
		}
	}
}

type testDevices struct {
	gotUser, gotID uuid.UUID
	gotPlatform    string
	conflict       bool
	revoked        bool
}

func (d *testDevices) Register(_ context.Context, u, i uuid.UUID, p, v string) error {
	d.gotUser, d.gotID, d.gotPlatform = u, i, p
	if d.conflict {
		return push.TokenConflict
	}
	return nil
}
func (d *testDevices) Revoke(_ context.Context, u, i uuid.UUID) error {
	d.gotUser, d.gotID, d.revoked = u, i, true
	return nil
}
func TestDeviceRoutes(t *testing.T) {
	u, id := uuid.New(), uuid.New()
	f := fixture{owner: u}
	d := new(testDevices)
	a := API{Store: f, Hub: f, Devices: d}
	m := a.Routes()
	path := Base + "/devices/" + id.String()
	body := `{"platform":"ios","expo_push_token":"ExpoPushToken[fake]"}`
	request := func(method, path, user, data string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(data))
		if user != "" {
			r.Header.Set("X-User-ID", user)
		}
		w := httptest.NewRecorder()
		m.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s wanted %d got %d: %s", method, want, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	request("PUT", path, "", body, 401)
	request("PUT", path, u.String(), body+"{}", 400)
	request("PUT", path, u.String(), body, 204)
	if d.gotUser != u || d.gotID != id || d.gotPlatform != "ios" {
		t.Fatal("handler did not scope registration to header/install UUID")
	}
	d.conflict = true
	if b := request("PUT", path, u.String(), body, 409); !strings.Contains(b, "push_token_already_registered") || strings.Contains(b, "ExpoPushToken") {
		t.Fatal("wrong public error")
	}
	request("DELETE", path, u.String(), "", 204)
	if !d.revoked || d.gotUser != u || d.gotID != id {
		t.Fatal("logout not scoped")
	}
}

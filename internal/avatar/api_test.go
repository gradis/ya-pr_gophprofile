package avatar

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/png"
	"mime/multipart"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

type mem map[string][]byte

func (m mem) check(context.Context) error {
	if m == nil {
		return errors.New("offline")
	}
	return nil
}

func (m mem) put(_ context.Context, k string, data []byte, _ string) error {
	if m == nil {
		return errors.New("offline")
	}
	m[k] = data
	return nil
}

func (m mem) get(_ context.Context, k string) ([]byte, error) {
	if m[k] == nil {
		return nil, errors.New("missing")
	}
	return m[k], nil
}

func (m mem) remove(_ context.Context, k string) error { delete(m, k); return nil }

func sample(t *testing.T) []byte {
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 8, 12))); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

const id = "a48b5500-248e-4e31-af86-e45b1a2e8c60"
const path = "/api/v1/avatars/" + id

func TestAPI(t *testing.T) {
	const post = "/api/v1/avatars"
	a, m := setup(t)
	h := a.routes()
	data := sample(t)
	a.files.(mem)[id] = data
	check := func(t *testing.T, method, url, user string, payload []byte, status int) string {
		t.Helper()
		var buf bytes.Buffer
		form := multipart.NewWriter(&buf)
		if payload != nil {
			f, err := form.CreateFormFile("file", "image.png")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.Write(payload); err != nil {
				t.Fatal(err)
			}
			if err = form.Close(); err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest(method, url, &buf)
		r.Header.Set("X-User-ID", user)
		r.Header.Set("Content-Type", form.FormDataContentType())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", method, url, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	t.Run("health", func(t *testing.T) {
		check(t, "GET", "/health", "", nil, 200)

		a.brokerOK = func(context.Context) error { return errors.New("offline") }
		check(t, "GET", "/health", "", nil, 503)
	})
	t.Run("validation", func(t *testing.T) {
		check(t, "GET", "/", "", nil, 200)
		check(t, "GET", "/api/v1/users/alice/avatars?limit=101", "", nil, 400)
		check(t, "GET", "/api/v1/avatars/no", "", nil, 400)

		check(t, "POST", post, "", data, 400)
		check(t, "POST", post, "alice", nil, 400)
		check(t, "POST", post, "alice", []byte("bad"), 400)
		check(t, "POST", post, "alice", make([]byte, limit+1), 413)
	})
	t.Run("upload", func(t *testing.T) {
		a.files = mem(nil)
		check(t, "POST", post, "alice", data, 503)
		a.files = mem{id: data}
		m.err = errors.New("offline")
		check(t, "POST", post, "alice", data, 503)
		if len(a.files.(mem)) != 1 {
			t.Fatal("orphaned upload")
		}
		m.err = nil
		m.row = []any{time.Now()}
		check(t, "POST", post, "alice", data, 201)
	})
	query := func(state status) {
		m.row = nil
		if state != "" {
			m.row = []any{id, "alice", "x", "image/png", len(data), 8, 12, state, time.Now(), time.Now()}
		}
	}
	t.Run("read", func(t *testing.T) {
		m.err = nil
		m.row = nil
		check(t, "GET", "/api/v1/users/a%40example.com/avatars", "", nil, 200)
		if !reflect.DeepEqual(m.args, []any{"a@example.com", 25, 0}) {
			t.Fatal(m.args)
		}
		query(processing)
		if !strings.Contains(check(t, "GET", path+"/metadata", "", nil, 200), `"thumbnails":[]`) {
			t.Fatal("empty thumbnails")
		}
		query(completed)
		check(t, "GET", path+"?size=original", "", nil, 200)
		query("completed")
		if check(t, "GET", path, "", nil, 200) != string(data) {
			t.Fatal("original")
		}
		query("completed")
		if !strings.Contains(check(t, "GET", path+"/metadata", "", nil, 200), "300x300") {
			t.Fatal("metadata")
		}
		query("completed")
		check(t, "GET", path+"?size=no", "", nil, 400)
		query("processing")
		check(t, "GET", path+"?size=100x100", "", nil, 404)
		query("completed")
		check(t, "GET", path+"?size=300x300", "", nil, 503)
		query("")
		check(t, "GET", path, "", nil, 404)
		query("")
		check(t, "GET", "/api/v1/users/alice/avatar", "", nil, 200)
		query("processing")
		check(t, "GET", "/api/v1/users/alice/avatars", "", nil, 200)
		query("completed")
		check(t, "DELETE", path, "", nil, 403)
	})
	t.Run("delete", func(t *testing.T) {
		m.err = nil
		query(completed)
		check(t, "DELETE", path, "bob", nil, 403)
		query("completed")

		check(t, "DELETE", path, "alice", nil, 204)
		m.err = errors.New("offline")
		check(t, "GET", path, "", nil, 503)
	})
}

package avatar

import (
	"bytes"
	"context"
	"errors"
	"github.com/DATA-DOG/go-sqlmock"
	"image"
	"image/png"
	"mime/multipart"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type mem map[string][]byte

func (m mem) check(context.Context) bool { return m != nil }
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
func setup(t *testing.T) (*app, sqlmock.Sqlmock) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		db.Close()
	})
	return &app{db, mem{}, func() bool { return true }}, m
}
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
	a, m := setup(t)
	h := a.routes()
	data := sample(t)
	a.files.(mem)[id] = data
	check := func(method, url, user string, payload []byte, status int) string {
		t.Helper()
		var buf bytes.Buffer
		form := multipart.NewWriter(&buf)
		if payload != nil {
			f, err := form.CreateFormFile("file", "image.png")
			if err != nil {
				t.Fatal(err)
			}
			f.Write(payload)
			form.Close()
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
	check("GET", "/health", "", nil, 200)
	a.brokerOK = func() bool { return false }
	check("GET", "/health", "", nil, 503)
	check("GET", "/api/v1/avatars/no", "", nil, 400)
	const post = "/api/v1/avatars"
	check("POST", post, "", data, 400)
	check("POST", post, "alice", nil, 400)
	check("POST", post, "alice", []byte("bad"), 400)
	check("POST", post, "alice", make([]byte, limit+1), 413)
	m.ExpectQuery("INSERT INTO avatars").WillReturnRows(sqlmock.NewRows([]string{"created_at"}).AddRow(time.Now()))
	check("POST", post, "alice", data, 201)
	query := func(state string) {
		rows := sqlmock.NewRows(strings.Fields("id owner name mime bytes width height status created updated"))
		if state != "" {
			rows.AddRow(id, "alice", "x", "image/png", len(data), 8, 12, state, time.Now(), time.Now())
		}
		m.ExpectQuery("SELECT id").WillReturnRows(rows)
	}
	query("completed")
	if check("GET", path, "", nil, 200) != string(data) {
		t.Fatal("original")
	}
	query("completed")
	if !strings.Contains(check("GET", path+"/metadata", "", nil, 200), "300x300") {
		t.Fatal("metadata")
	}
	query("completed")
	check("GET", path+"?size=no", "", nil, 400)
	query("processing")
	check("GET", path+"?size=100x100", "", nil, 404)
	query("completed")
	check("GET", path+"?size=300x300", "", nil, 503)
	query("")
	check("GET", path, "", nil, 404)
	query("")
	check("GET", "/api/v1/users/alice/avatar", "", nil, 200)
	query("processing")
	check("GET", "/api/v1/users/alice/avatars", "", nil, 200)
	query("completed")
	check("DELETE", path, "bob", nil, 403)
	query("completed")
	m.ExpectExec("UPDATE avatars").WillReturnResult(sqlmock.NewResult(0, 1))
	check("DELETE", path, "alice", nil, 204)
	m.ExpectQuery("SELECT id").WillReturnError(errors.New("offline"))
	check("GET", path, "", nil, 503)
}

func TestWorker(t *testing.T) {
	a, m := setup(t)
	files := a.files.(mem)
	files[id] = sample(t)
	run := func(before, after string) {
		t.Helper()
		m.ExpectBegin()
		m.ExpectQuery("SELECT status").WithArgs(id).WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(before))
		if after == "" {
			m.ExpectRollback()
		} else {
			m.ExpectExec("UPDATE avatars").WithArgs(id, after).WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectCommit()
		}
		if err := a.process(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	run("processing", "completed")
	run("completed", "")
	for i, size := range sizes {
		d, mime, err := parse(files[id+"/"+size])
		if err != nil || mime != "image/jpeg" || d.Width != d.Height || d.Width != []int{100, 300}[i] {
			t.Fatal(d, mime, err)
		}
	}
	run("deleting", "deleted")
	run("deleted", "")
	if len(files) != 0 {
		t.Fatal("not deleted")
	}
}

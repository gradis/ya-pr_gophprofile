// Package avatar implements the GophProfile HTTP API and background jobs.
package avatar

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"image"
	"image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

const limit = 10 << 20

var ownerRE = regexp.MustCompile("^[a-zA-Z0-9@._+-]{1,255}$")
var sizes = []string{"100x100", "300x300"}

type dimensions struct {
	Width  int `json:"width"`
	Height int `json:"height"`
}
type record struct {
	ID         string              `json:"id"`
	User       string              `json:"user_id"`
	Name       string              `json:"file_name"`
	MIME       string              `json:"mime_type"`
	Size       int                 `json:"size"`
	Dimensions dimensions          `json:"dimensions"`
	Status     string              `json:"status"`
	Created    time.Time           `json:"created_at"`
	Updated    time.Time           `json:"updated_at"`
	URL        string              `json:"url"`
	Thumbs     []map[string]string `json:"thumbnails"`
}
type storage interface {
	put(context.Context, string, []byte, string) error
	get(context.Context, string) ([]byte, error)
	remove(context.Context, string) error
	check(context.Context) bool
}
type app struct {
	db       *sql.DB
	files    storage
	brokerOK func() bool
}

func (a *app) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(observe)
	r.Handle("/metrics", promhttp.Handler())
	r.Get("/", func(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, "web/static/index.html") })
	r.Get("/health", a.health)
	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/avatars", a.upload)
		r.Get("/avatars/{id}/metadata", a.read)
		r.Get("/users/{user}/avatars", a.read)
		for _, path := range []string{"/avatars/{id}", "/users/{user}/avatar"} {
			r.Get(path, a.read)
			r.Delete(path, a.read)
		}
	})
	return r
}
func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, code int, msg string) {
	reply(w, code, map[string]string{"error": msg})
}
func (a *app) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	checks := map[string]bool{"postgres": a.db.PingContext(ctx) == nil, "s3": a.files.check(ctx), "rabbitmq": a.brokerOK()}
	code := 200
	for _, ok := range checks {
		if !ok {
			code = 503
		}
	}
	reply(w, code, checks)
}
func parse(data []byte) (dimensions, string, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 16384 || cfg.Height > 16384 || cfg.Width*cfg.Height > 16000000 {
		return dimensions{}, "", errors.New("invalid dimensions")
	}
	if _, _, err = image.Decode(bytes.NewReader(data)); err != nil {
		return dimensions{}, "", err
	}
	return dimensions{cfg.Width, cfg.Height}, "image/" + format, nil
}
func thumb(src image.Image, n int) ([]byte, error) {
	b := src.Bounds()
	side := min(b.Dx(), b.Dy())
	p := b.Min.Add(image.Pt((b.Dx()-side)/2, (b.Dy()-side)/2))
	dst := image.NewRGBA(image.Rect(0, 0, n, n))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, image.Rectangle{Min: p, Max: p.Add(image.Pt(side, side))}, draw.Src, nil)
	var buf bytes.Buffer
	err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 88})
	return buf.Bytes(), err
}
func (a *app) upload(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	user := r.Header.Get("X-User-ID")
	if !ownerRE.MatchString(user) {
		fail(w, 400, "Invalid X-User-ID")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit+65536)
	f, h, err := r.FormFile("file")
	var large *http.MaxBytesError
	if errors.As(err, &large) || err == nil && h.Size > limit {
		if f != nil {
			f.Close()
		}
		reply(w, 413, map[string]any{"error": "File too large", "max_size": limit})
		return
	}
	if err != nil {
		fail(w, 400, "Missing file")
		return
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		fail(w, 400, "Unreadable file")
		return
	}
	dims, mime, err := parse(data)
	if err != nil {
		fail(w, 400, "Expected JPEG, PNG or WebP up to 16 megapixels")
		return
	}
	id := uuid.NewString()
	if a.files.put(ctx, id, data, mime) != nil {
		fail(w, 503, "Storage unavailable")
		return
	}
	var created time.Time
	err = a.db.QueryRowContext(ctx, "INSERT INTO avatars(id,owner,name,mime,bytes,width,height,trace_parent) VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING created_at", id, user, h.Filename, mime, len(data), dims.Width, dims.Height, parent(ctx)).Scan(&created)
	if err != nil {
		fail(w, 503, "Database unavailable")
		return
	}
	reply(w, 201, record{ID: id, User: user, Name: h.Filename, MIME: mime, Size: len(data), Dimensions: dims, Status: "processing", Created: created, Updated: created, URL: "/api/v1/avatars/" + id})
}

func (a *app) find(ctx context.Context, id, user string, list bool) ([]record, error) {
	q := "SELECT id,owner,name,mime,bytes,width,height,status,created_at,updated_at FROM avatars WHERE deleted_at IS NULL AND "
	arg := user
	if id != "" {
		q += "id=$1"
		arg = id
	} else {
		q += "owner=$1"
	}
	q += " ORDER BY created_at DESC"
	if !list {
		q += " LIMIT 1"
	}
	rows, err := a.db.QueryContext(ctx, q, arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []record{}
	for rows.Next() {
		var v record
		if err = rows.Scan(&v.ID, &v.User, &v.Name, &v.MIME, &v.Size, &v.Dimensions.Width, &v.Dimensions.Height, &v.Status, &v.Created, &v.Updated); err != nil {
			return nil, err
		}
		v.URL = "/api/v1/avatars/" + v.ID
		if v.Status == "completed" {
			for _, sz := range sizes {
				v.Thumbs = append(v.Thumbs, map[string]string{"size": sz, "url": v.URL + "?size=" + sz})
			}
		}
		items = append(items, v)
	}
	return items, rows.Err()
}
func (a *app) read(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id, user := chi.URLParam(r, "id"), chi.URLParam(r, "user")
	if id != "" && uuid.Validate(id) != nil || user != "" && !ownerRE.MatchString(user) {
		fail(w, 400, "Invalid identifier")
		return
	}
	pattern := chi.RouteContext(ctx).RoutePattern()
	list := pattern == "/api/v1/users/{user}/avatars"
	items, err := a.find(ctx, id, user, list)
	if err != nil {
		fail(w, 503, "Database unavailable")
		return
	}
	if list {
		reply(w, 200, items)
		return
	}
	if len(items) == 0 {
		if user != "" && r.Method == "GET" {
			w.Header().Set("Content-Type", "image/svg+xml")
			io.WriteString(w, `<svg xmlns="http://www.w3.org/2000/svg" width="100" height="100"><rect width="100" height="100" fill="#abc"/><circle cx="50" cy="33" r="20" fill="white"/><ellipse cx="50" cy="100" rx="40" ry="40" fill="white"/></svg>`)
			return
		}
		fail(w, 404, "Avatar not found")
		return
	}
	v := items[0]
	if r.Method == "DELETE" {
		if r.Header.Get("X-User-ID") != v.User {
			fail(w, 403, "Forbidden")
			return
		}
		_, err = a.db.ExecContext(ctx, "UPDATE avatars SET deleted_at=now(),updated_at=now(),status='deleting',retry_at=now(),attempts=0,trace_parent=$2 WHERE id=$1 AND deleted_at IS NULL", v.ID, parent(ctx))
		if err != nil {
			fail(w, 503, "Database unavailable")
			return
		}
		w.WriteHeader(204)
		return
	}
	if pattern == "/api/v1/avatars/{id}/metadata" {
		reply(w, 200, v)
		return
	}
	key := v.ID
	switch sz := r.URL.Query().Get("size"); sz {
	case "", "original":
	case "100x100", "300x300":
		if v.Status != "completed" {
			fail(w, 404, "Thumbnail unavailable")
			return
		}
		key += "/" + sz
		v.MIME = "image/jpeg"
	default:
		fail(w, 400, "Invalid size")
		return
	}
	data, err := a.files.get(ctx, key)
	if err != nil {
		fail(w, 503, "Storage unavailable")
		return
	}
	w.Header().Set("Content-Type", v.MIME)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Write(data)
}

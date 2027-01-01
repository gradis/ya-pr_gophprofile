// Package avatar implements the GophProfile HTTP API and background jobs.
package avatar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/jpeg"
	_ "image/png"
	"io"
	"log/slog"

	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/gradis/ya-pr_gophprofile/web"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/minio/minio-go/v7"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

const limit = 10 << 20

var ownerRE = regexp.MustCompile("^[a-zA-Z0-9@._+-]{1,255}$")
var sizes = []struct {
	name string
	side int
}{{"100x100", 100}, {"300x300", 300}}

type status string

const (
	processing status = "processing"
	completed  status = "completed"
	deleting   status = "deleting"
	deleted    status = "deleted"
	failed     status = "failed"
)

type database interface {
	Ping(context.Context) error
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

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
	Status     status              `json:"status"`
	Created    time.Time           `json:"created_at"`
	Updated    time.Time           `json:"updated_at"`
	URL        string              `json:"url"`
	Thumbs     []map[string]string `json:"thumbnails"`
}
type storage interface {
	put(context.Context, string, []byte, string) error
	get(context.Context, string) ([]byte, error)
	remove(context.Context, string) error
	check(context.Context) error
}
type app struct {
	logger   *slog.Logger
	db       database
	files    storage
	brokerOK func(context.Context) error
}

func (a *app) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(a.observe)
	r.Handle("/metrics", promhttp.Handler())
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "index.html", time.Time{}, bytes.NewReader(web.Index))
	})
	r.Get("/health", a.health)
	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/avatars", a.upload)
		r.Get("/avatars/{id}/metadata", a.read(metadata))
		r.Get("/users/{user}/avatars", a.read(gallery))
		for _, path := range []string{"/avatars/{id}", "/users/{user}/avatar"} {
			r.Get(path, a.read(picture))
			r.Delete(path, a.read(removeAvatar))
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

func (a *app) problem(ctx context.Context, w http.ResponseWriter, op string, err error) {
	var obj minio.ErrorResponse
	var dbErr *pgconn.PgError
	code := 503
	switch {
	case errors.Is(err, context.Canceled):
		fail(w, http.StatusRequestTimeout, http.StatusText(http.StatusRequestTimeout))
		return
	case errors.Is(err, pgx.ErrNoRows), errors.As(err, &obj) && obj.Code == "NoSuchKey":
		fail(w, 404, "Avatar not found")
		return
	case errors.Is(err, context.DeadlineExceeded):
		code = 504
	case errors.Is(err, errOversize), errors.As(err, &dbErr):
		code = 500
	}
	a.logger.ErrorContext(ctx, op, "error", err)
	fail(w, code, http.StatusText(code))
}

func (a *app) health(w http.ResponseWriter, r *http.Request) {
	type result struct {
		name string
		err  error
	}
	probes := map[string]func(context.Context) error{"postgres": a.db.Ping, "s3": a.files.check, "rabbitmq": a.brokerOK}
	results := make(chan result, len(probes))
	for name, probe := range probes {
		go func() {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			results <- result{name, probe(ctx)}
		}()
	}
	checks := map[string]bool{}
	code := 200
	for range probes {
		v := <-results
		checks[v.name] = v.err == nil
		if v.err != nil {
			code = 503
			a.logger.ErrorContext(r.Context(), "health probe", "component", v.name, "error", v.err)
		}
	}
	reply(w, code, checks)
}

func parse(data []byte) (dimensions, string, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 16384 || cfg.Height > 16384 || cfg.Width*cfg.Height > 16000000 {
		return dimensions{}, "", errors.New("invalid dimensions")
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
			_ = f.Close()
		}
		reply(w, 413, map[string]any{"error": "File too large", "max_size": limit})
		return
	}
	if err != nil {
		fail(w, 400, "Missing file")
		return
	}
	defer func() { _ = f.Close() }()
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
	if !utf8.ValidString(h.Filename) || utf8.RuneCountInString(h.Filename) > 255 {
		fail(w, 400, "Invalid filename")
		return
	}
	if err := a.files.put(ctx, id, data, mime); err != nil {
		a.problem(r.Context(), w, "upload "+id, err)
		return
	}
	var created time.Time
	err = a.db.QueryRow(ctx, "INSERT INTO avatars(id,owner,name,mime,bytes,width,height,trace_parent) VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING created_at", id, user, h.Filename, mime, len(data), dims.Width, dims.Height, parent(ctx)).Scan(&created)
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if e := a.files.remove(cleanup, id); e != nil {
			a.logger.ErrorContext(r.Context(), "cleanup upload", "id", id, "error", e)
		}
		a.problem(r.Context(), w, "insert "+id, err)
		return
	}
	reply(w, 201, record{ID: id, User: user, Name: h.Filename, MIME: mime, Size: len(data), Dimensions: dims, Status: processing, Thumbs: []map[string]string{}, Created: created, Updated: created, URL: "/api/v1/avatars/" + id})
}

func (a *app) find(ctx context.Context, id, user string, count, offset int) ([]record, error) {
	q := "SELECT id,owner,name,mime,bytes,width,height,status,created_at,updated_at FROM avatars WHERE deleted_at IS NULL AND "
	arg := user
	if id != "" {
		q += "id=$1"
		arg = id
	} else {
		q += "owner=$1"
	}
	q += " ORDER BY created_at DESC,id DESC LIMIT $2 OFFSET $3"
	rows, err := a.db.Query(ctx, q, arg, count, offset)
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
		v.Thumbs = []map[string]string{}
		if v.Status == completed {
			for _, sz := range sizes {
				v.Thumbs = append(v.Thumbs, map[string]string{"size": sz.name, "url": v.URL + "?size=" + sz.name})
			}
		}
		items = append(items, v)
	}
	return items, rows.Err()
}

type operation int

const (
	picture operation = iota
	metadata
	gallery
	removeAvatar
)

func (a *app) read(mode operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		id, user := chi.URLParam(r, "id"), chi.URLParam(r, "user")
		user, err := url.PathUnescape(user)
		if err != nil || id != "" && uuid.Validate(id) != nil || user != "" && !ownerRE.MatchString(user) {
			fail(w, 400, "Invalid identifier")
			return
		}
		count, offset := 1, 0
		if mode == gallery {
			count = 25
			for key, dst := range map[string]*int{"limit": &count, "offset": &offset} {
				if raw := r.URL.Query().Get(key); raw != "" {
					n, e := strconv.ParseInt(raw, 10, 32)
					if e != nil || n < 0 || key == "limit" && (n < 1 || n > 100) {
						fail(w, 400, "Invalid page")
						return
					}
					*dst = int(n)
				}
			}
		}
		items, err := a.find(ctx, id, user, count, offset)
		if err != nil {
			a.problem(r.Context(), w, "find avatar", err)
			return
		}
		if mode == gallery {
			reply(w, 200, items)
			return
		}
		if len(items) == 0 {
			if user != "" && mode == picture {
				w.Header().Set("Content-Type", "image/svg+xml")
				_, _ = io.WriteString(w, `<svg xmlns="http://www.w3.org/2000/svg" width="100" height="100"><rect width="100" height="100" fill="#abc"/><circle cx="50" cy="33" r="20" fill="white"/><ellipse cx="50" cy="100" rx="40" ry="40" fill="white"/></svg>`)
				return
			}
			fail(w, 404, "Avatar not found")
			return
		}
		v := items[0]
		if mode == removeAvatar {
			if r.Header.Get("X-User-ID") != v.User {
				fail(w, 403, "Forbidden")
				return
			}
			_, err = a.db.Exec(ctx, "UPDATE avatars SET deleted_at=now(),updated_at=now(),status='deleting',retry_at=coalesce(working_until,now()),attempts=0,token=NULL,trace_parent=$2 WHERE id=$1 AND deleted_at IS NULL", v.ID, parent(ctx))
			if err != nil {
				a.problem(r.Context(), w, "delete "+v.ID, err)
				return
			}
			w.WriteHeader(204)
			return
		}
		if mode == metadata {
			reply(w, 200, v)
			return
		}
		key := v.ID
		if sz := r.URL.Query().Get("size"); sz != "" && sz != "original" {
			valid := false
			for _, size := range sizes {
				if size.name == sz {
					valid = true
					break
				}
			}
			if !valid {
				fail(w, 400, "Invalid size")
				return
			}
			if v.Status != completed {
				fail(w, 404, "Thumbnail unavailable")
				return
			}
			key += "/" + sz
			v.MIME = "image/jpeg"
		}
		data, err := a.files.get(ctx, key)
		if err != nil {
			a.problem(r.Context(), w, "get "+key, err)
			return
		}
		w.Header().Set("Content-Type", v.MIME)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if _, err := w.Write(data); err != nil {
			a.logger.WarnContext(r.Context(), "write avatar", "error", err)
		}
	}
}

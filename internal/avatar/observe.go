package avatar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var (
	jobsTotal      = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "avatars_worker_jobs_total", Help: "Worker attempts by outcome."}, []string{"outcome"})
	jobTime        = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "avatars_worker_duration_seconds", Help: "Time processing a delivery."})
	requests       = promauto.NewCounterVec(prometheus.CounterOpts{Name: "avatars_http_requests_total", Help: "HTTP responses by route and status."}, []string{"route", "method", "code"})
	duration       = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "avatars_http_duration_seconds", Help: "HTTP latency."}, []string{"route"})
	uploads        = promauto.NewCounterVec(prometheus.CounterOpts{Name: "avatars_uploads_total", Help: "Upload attempts."}, []string{"status"})
	uploadDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "avatars_upload_duration_seconds", Help: "Upload HTTP duration by outcome."}, []string{"status"})
	storageBytes   = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_storage_bytes", Help: "Bytes in active originals."})
	connections    = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_db_connections", Help: "Open PostgreSQL connections."})
	depth          = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_queue_depth", Help: "Ready RabbitMQ messages."})
	drops          = promauto.NewCounter(prometheus.CounterOpts{Name: "avatars_log_drops_total", Help: "Log entries not delivered to Loki."})
)

type logQueue struct {
	mu     sync.Mutex
	closed bool
	lines  chan string
}

func (q *logQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	close(q.lines)
}

func (q *logQueue) Write(p []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		drops.Inc()
		return len(p), nil
	}
	select {
	case q.lines <- string(p):
	default:
		drops.Inc()
	}
	return len(p), nil
}

func (q *logQueue) send(ctx context.Context, url, service string) {
	c := &http.Client{Timeout: 2 * time.Second}
	for {
		select {
		case <-ctx.Done():
			drops.Add(float64(len(q.lines)))
			return
		case line, ok := <-q.lines:
			if !ok {
				return
			}
			stream := map[string]any{"stream": map[string]string{"service": service}, "values": [][2]string{{strconv.FormatInt(time.Now().UnixNano(), 10), line}}}
			b, _ := json.Marshal(map[string]any{"streams": []any{stream}})
			req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
			if err != nil {
				drops.Inc()
				continue
			}
			req.Header.Set("Content-Type", "application/json")
			res, err := c.Do(req)
			if err != nil {
				drops.Inc()
				continue
			}
			_ = res.Body.Close()
			if res.StatusCode/100 != 2 {
				drops.Inc()
			}
		}
	}
}

type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}
func (h traceHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(a)}
}
func (h traceHandler) WithGroup(g string) slog.Handler { return traceHandler{h.Handler.WithGroup(g)} }

func logOutput(url, service string) (io.Writer, func(context.Context)) {
	if url == "" {
		return os.Stdout, func(context.Context) {}
	}
	q := &logQueue{lines: make(chan string, 512)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); q.send(ctx, url, service) }()
	return io.MultiWriter(os.Stdout, q), func(stop context.Context) {
		defer cancel()
		q.close()
		select {
		case <-done:
		case <-stop.Done():
			cancel()
			<-done
		}
	}
}

func Telemetry(ctx context.Context, worker bool) (*slog.Logger, func(), error) {
	service := "avatar-api"
	if worker {
		service = "avatar-worker"
	}
	var level slog.Level
	if raw := os.Getenv("LOG_LEVEL"); raw != "" {
		if err := level.UnmarshalText([]byte(raw)); err != nil {
			return nil, nil, fmt.Errorf("LOG_LEVEL: %w", err)
		}
	}
	opts := []sdk.TracerProviderOption{
		sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(0.1))),
		sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		exp, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, nil, err
		}
		opts = append(opts, sdk.WithBatcher(exp, sdk.WithBatchTimeout(time.Second)))
	}
	out, flush := logOutput(os.Getenv("LOKI_URL"), service)
	logger := slog.New(traceHandler{slog.NewJSONHandler(out, &slog.HandlerOptions{Level: level})}).With("service", service)
	oldProvider, oldProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	tp := sdk.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return logger, func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		flush(stop)
		traceStop, traceCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer traceCancel()
		_ = tp.Shutdown(traceStop)
		otel.SetTracerProvider(oldProvider)
		otel.SetTextMapPropagator(oldProp)
	}, nil
}

func carrier(ctx context.Context) propagation.MapCarrier {
	c := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, c)
	return c
}

// Existing jobs may contain only the original traceparent string.
func parent(ctx context.Context) string {
	b, _ := json.Marshal(carrier(ctx))
	return string(b)
}
func resume(ctx context.Context, value string) context.Context {
	var c propagation.MapCarrier
	if json.Unmarshal([]byte(value), &c) != nil {
		c = propagation.MapCarrier{"traceparent": value}
	}
	return otel.GetTextMapPropagator().Extract(ctx, c)
}
func messageHeaders(ctx context.Context) amqp.Table {
	headers := amqp.Table{}
	for k, v := range carrier(ctx) {
		headers[k] = v
	}
	return headers
}
func messageContext(ctx context.Context, headers amqp.Table) context.Context {
	c := propagation.MapCarrier{}
	prop := otel.GetTextMapPropagator()
	for _, k := range prop.Fields() {
		if v, ok := headers[k].(string); ok {
			c[k] = v
		}
	}
	return prop.Extract(ctx, c)
}

func begin(ctx context.Context, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	return otel.Tracer("gophprofile").Start(ctx, name, trace.WithSpanKind(kind))
}

func (a *app) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		ctx, span := begin(otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header)), "HTTP", trace.SpanKindServer)
		defer span.End()
		traceID := span.SpanContext().TraceID().String()
		w.Header().Set("X-Trace-ID", traceID)
		rw := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(rw, r.WithContext(ctx))
		route := chi.RouteContext(ctx).RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		code := rw.Status()
		if code == 0 {
			code = 200
		}
		method := r.Method
		switch method {
		case "GET", "POST", "DELETE":
		default:
			method = "OTHER"
		}
		elapsed := time.Since(start)
		requests.WithLabelValues(route, method, strconv.Itoa(code)).Inc()
		duration.WithLabelValues(route).Observe(elapsed.Seconds())
		span.SetName(method + " " + route)
		span.SetAttributes(attribute.Int("http.response.status_code", code), attribute.String("http.route", route))
		level := slog.LevelInfo
		if code >= 500 {
			level = slog.LevelError
			span.SetStatus(codes.Error, http.StatusText(code))
		}
		if method == "POST" && route == "/api/v1/avatars" {
			status := "success"
			if code >= 400 {
				status = "error"
			}
			uploads.WithLabelValues(status).Inc()
			uploadDuration.WithLabelValues(status).Observe(elapsed.Seconds())
		}
		a.logger.Log(ctx, level, "request", "route", route, "status", code, "duration_ms", elapsed.Milliseconds())
	})
}

// Do not export SQL parameters or raw statements.
type sqlTracer struct{}

func (sqlTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	// Only trace work attached to a request or job, never idle polling.
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	op, _, _ := strings.Cut(strings.TrimSpace(data.SQL), " ")
	op = strings.ToUpper(op)
	switch op {
	case "SELECT", "UPDATE", "INSERT", "DELETE":
	default:
		op = "QUERY"
	}
	ctx, span := begin(ctx, "postgresql "+op, trace.SpanKindClient)
	span.SetAttributes(attribute.String("db.system.name", "postgresql"), attribute.String("db.operation.name", op))
	return ctx
}

func (sqlTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	if !span.SpanContext().IsValid() {
		return
	}
	span.SetAttributes(attribute.Int64("db.response.returned_rows", data.CommandTag.RowsAffected()))
	if data.Err != nil && !errors.Is(data.Err, context.Canceled) && !errors.Is(data.Err, pgx.ErrNoRows) {
		// Error messages can include SQL, parameters or conflicting values.
		kind := "database"
		var pgErr *pgconn.PgError
		var connErr *pgconn.ConnectError
		var netErr net.Error
		switch {
		case errors.As(data.Err, &pgErr):
			kind = pgErr.SQLState()
			span.SetAttributes(attribute.String("db.response.status_code", kind))
		case errors.Is(data.Err, context.DeadlineExceeded), pgconn.Timeout(data.Err):
			kind = "timeout"
		case errors.As(data.Err, &connErr), errors.As(data.Err, &netErr), errors.Is(data.Err, io.EOF):
			kind = "connection"
		}
		span.SetAttributes(attribute.String("error.type", kind))
		span.SetStatus(codes.Error, "database operation failed")
	}
	span.End()
}

// Cancellations and empty query results are expected control flow.
func recordFailure(span trace.Span, err error) {
	if err == nil || rejected(err) || errors.Is(err, context.Canceled) || errors.Is(err, pgx.ErrNoRows) {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, "operation failed")
}

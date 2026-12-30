package avatar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5"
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
	requests       = promauto.NewCounterVec(prometheus.CounterOpts{Name: "avatars_http_requests_total", Help: "HTTP responses by route and status."}, []string{"route", "method", "code"})
	duration       = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "avatars_http_duration_seconds", Help: "HTTP latency."}, []string{"route"})
	uploads        = promauto.NewCounterVec(prometheus.CounterOpts{Name: "avatars_uploads_total", Help: "Upload attempts."}, []string{"status"})
	uploadDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "avatars_upload_duration_seconds", Help: "Upload HTTP duration by outcome."}, []string{"status"})
	storageBytes   = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_storage_bytes", Help: "Bytes in active originals."})
	connections    = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_db_connections", Help: "Open PostgreSQL connections."})
	depth          = promauto.NewGauge(prometheus.GaugeOpts{Name: "avatars_queue_depth", Help: "Ready RabbitMQ messages."})
	drops          = promauto.NewCounter(prometheus.CounterOpts{Name: "avatars_log_drops_total", Help: "Log entries not delivered to Loki."})
)

type logQueue chan string

func (q logQueue) Write(p []byte) (int, error) {
	select {
	case q <- string(p):
	default:
		drops.Inc()
	}
	return len(p), nil
}

func (q logQueue) send(ctx context.Context, url, service string) {
	c := &http.Client{Timeout: 2 * time.Second}
	for {
		select {
		case <-ctx.Done():
			return
		case line := <-q:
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

func Telemetry(ctx context.Context, worker bool) (func(), error) {
	service := "avatar-api"
	if worker {
		service = "avatar-worker"
	}
	var out io.Writer = os.Stdout
	if url := os.Getenv("LOKI_URL"); url != "" {
		q := make(logQueue, 512)
		go q.send(ctx, url, service)
		out = io.MultiWriter(out, q)
	}
	var level slog.Level
	_ = level.UnmarshalText([]byte(os.Getenv("LOG_LEVEL")))
	slog.SetDefault(slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: level})).With("service", service))
	opts := []sdk.TracerProviderOption{sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", service)))}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		exp, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdk.WithBatcher(exp, sdk.WithBatchTimeout(time.Second)))
	}
	tp := sdk.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tp.Shutdown(stop)
	}, nil
}

func parent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

func resume(ctx context.Context, value string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": value})
}

func begin(ctx context.Context, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	return otel.Tracer("gophprofile").Start(ctx, name, trace.WithSpanKind(kind))
}

func observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		ctx, span := begin(resume(r.Context(), r.Header.Get("traceparent")), "HTTP", trace.SpanKindServer)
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
		} else if code >= 400 {
			level = slog.LevelWarn
		}
		if method == "POST" && route == "/api/v1/avatars" {
			status := "success"
			if code >= 400 {
				status = "error"
			}
			uploads.WithLabelValues(status).Inc()
			uploadDuration.WithLabelValues(status).Observe(elapsed.Seconds())
		}
		slog.Log(ctx, level, "request", "trace_id", traceID, "route", route, "status", code, "duration_ms", elapsed.Milliseconds())
	})
}

// Do not export SQL parameters or raw statements.
type sqlTracer struct{}

func (sqlTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	ctx, _ = begin(ctx, "postgresql query", trace.SpanKindClient)
	return ctx
}

func (sqlTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	recordFailure(span, data.Err)
	span.End()
}

// Cancellations and empty query results are expected control flow.
func recordFailure(span trace.Span, err error) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, pgx.ErrNoRows) {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, "operation failed")
}

func traceLogger(ctx context.Context) *slog.Logger {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return slog.Default()
	}
	return slog.With("trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
}

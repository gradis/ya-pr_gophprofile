package avatar

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"go.opentelemetry.io/otel/trace"
)

func TestTraceAcrossQueue(t *testing.T) {
	t.Setenv("LOKI_URL", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	logger, shutdown, err := Telemetry(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown()
	a, _ := setup(t)
	a.logger = logger
	h := a.routes()
	r := httptest.NewRequest("GET", "/health", nil)
	const id = "aabbccddeeff00112233445566778899"
	r.Header.Set("traceparent", "00-"+id+"-1234567890abcdef-01")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Header().Get("X-Trace-ID") != id {
		t.Fatal(w.Header())
	}
	r.Header.Set("tracestate", "vendor=xyz")
	ctx := otel.GetTextMapPropagator().Extract(t.Context(), propagation.HeaderCarrier(r.Header))
	idle := sqlTracer{}.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: "UPDATE avatars"})
	if trace.SpanContextFromContext(idle).IsValid() {
		t.Fatal("poll created a root span")
	}
	unsampled, off := begin(resume(t.Context(), "00-"+id+"-1234567890abcdef-00"), "off", trace.SpanKindServer)
	off.End()
	if trace.SpanContextFromContext(unsampled).IsSampled() {
		t.Fatal("ignored parent sampling decision")
	}
	for _, kind := range []trace.SpanKind{trace.SpanKindProducer, trace.SpanKindConsumer} {
		child, span := begin(ctx, "test", kind)
		ctx = resume(context.Background(), parent(child))
		ctx = messageContext(t.Context(), messageHeaders(ctx))
		if sc := trace.SpanContextFromContext(ctx); sc.TraceState().String() != "vendor=xyz" || !sc.IsSampled() {
			t.Fatal("lost state or sampled flag")
		}
		span.End()
		if trace.SpanContextFromContext(ctx).TraceID().String() != id {
			t.Fatal("trace lost")
		}
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "avatars_http_requests_total") || strings.Contains(w.Body.String(), id) {
		t.Fatal("metric missing or unbounded label")
	}
}
func TestLogShipping(t *testing.T) {
	result := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Streams []struct {
				Stream map[string]string
				Values [][2]string
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Streams) != 1 || len(body.Streams[0].Values) != 1 || body.Streams[0].Stream["service"] != "test" {
			t.Error("bad push")
			return
		}
		result <- body.Streams[0].Values[0][1]
		w.WriteHeader(204)
	}))
	defer srv.Close()
	q := &logQueue{lines: make(chan string, 1)}
	if _, err := q.Write([]byte("event")); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Write([]byte("overflow")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go q.send(ctx, srv.URL, "test")
	select {
	case line := <-result:
		if line != "event" {
			t.Fatal(line)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("delivery timeout")
	}
}

func TestTelemetryShutdown(t *testing.T) {
	t.Setenv("LOG_LEVEL", "warning")
	if _, _, err := Telemetry(t.Context(), true); err == nil {
		t.Fatal("accepted invalid level")
	}
	t.Setenv("LOG_LEVEL", "info")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	t.Setenv("LOKI_URL", srv.URL)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	old := otel.GetTracerProvider()
	oldLogger := slog.Default()
	logger, stop, err := Telemetry(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	logger.InfoContext(context.WithoutCancel(ctx), "last delivery")
	logger.Info("stopped")
	stop()
	if received.Load() != 2 || old != otel.GetTracerProvider() || oldLogger != slog.Default() {
		t.Fatal("lost logs or leaked global state")
	}
	logger.Info("late write")
}

func TestWorkerFailureLevels(t *testing.T) {
	for _, tc := range []struct {
		name      string
		data      []byte
		level     string
		status    status
		spanError bool
	}{
		{"invalid", []byte("broken"), "INFO", failed, false},
		{"storage", nil, "ERROR", processing, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, m := setup(t)
			m.row = []any{processing, 0}
			a.files.(mem)[id] = tc.data
			var buf bytes.Buffer
			a.logger = slog.New(traceHandler{slog.NewJSONHandler(&buf, nil)}).With("service", "worker")
			rec := tracetest.NewSpanRecorder()
			tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(rec))
			prev := otel.GetTracerProvider()
			otel.SetTracerProvider(tp)
			defer func() { otel.SetTracerProvider(prev); _ = tp.Shutdown(context.Background()) }()
			ctx, span := begin(t.Context(), "consume", trace.SpanKindConsumer)
			err := a.process(ctx, id, "token")
			span.End()
			if err != nil || m.update[2] != tc.status {
				t.Fatal(err, m.update)
			}
			var log map[string]any
			if err = json.Unmarshal(buf.Bytes(), &log); err != nil || log["level"] != tc.level || log["span_id"] != span.SpanContext().SpanID().String() || log["trace_id"] != span.SpanContext().TraceID().String() {
				t.Fatal(err, buf.String())
			}
			spans := rec.Ended()
			if len(spans) != 2 || (spans[0].Status().Code == codes.Error) != tc.spanError || spans[1].Status().Code == codes.Error {
				t.Fatal("unexpected error classification", spans)
			}
		})
	}
}

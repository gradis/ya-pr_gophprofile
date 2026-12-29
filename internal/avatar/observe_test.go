package avatar

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func TestTraceAcrossQueue(t *testing.T) {
	t.Setenv("LOKI_URL", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := Telemetry(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown()
	a, _ := setup(t)
	h := a.routes()
	r := httptest.NewRequest("GET", "/health", nil)
	const id = "aabbccddeeff00112233445566778899"
	r.Header.Set("traceparent", "00-"+id+"-1234567890abcdef-01")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Header().Get("X-Trace-ID") != id {
		t.Fatal(w.Header())
	}
	ctx := resume(t.Context(), r.Header.Get("traceparent"))
	for _, kind := range []trace.SpanKind{trace.SpanKindProducer, trace.SpanKindConsumer} {
		child, span := begin(ctx, "test", kind)
		ctx = resume(context.Background(), parent(child))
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
	q := make(logQueue, 1)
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

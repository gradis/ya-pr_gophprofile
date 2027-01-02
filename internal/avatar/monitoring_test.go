package avatar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestSQLFailureAttributes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		kind string
	}{
		{"constraint", fmt.Errorf("query: %w", &pgconn.PgError{Code: "23505", Message: "sensitive", Detail: "sensitive"}), "23505"},
		{"timeout", context.DeadlineExceeded, "timeout"},
		{"connection", io.EOF, "connection"},
		{"other", errors.New("sensitive"), "database"},
		{"empty", pgx.ErrNoRows, ""},
		{"cancel", context.Canceled, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			provider := sdk.NewTracerProvider(sdk.WithSpanProcessor(rec))
			defer func() { _ = provider.Shutdown(context.Background()) }()
			ctx, _ := provider.Tracer("test").Start(t.Context(), "postgresql INSERT")
			sqlTracer{}.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: tc.err})
			span := rec.Ended()[0]
			attrs := map[string]string{}
			for _, a := range span.Attributes() {
				attrs[string(a.Key)] = a.Value.AsString()
			}
			if attrs["error.type"] != tc.kind || (span.Status().Code == codes.Error) != (tc.kind != "") {
				t.Fatalf("status %v attributes %v", span.Status(), attrs)
			}
			if tc.kind == "23505" && attrs["db.response.status_code"] != tc.kind {
				t.Fatal(attrs)
			}
			if strings.Contains(fmt.Sprint(span.Status(), span.Attributes(), span.Events()), "sensitive") {
				t.Fatal("leaked PostgreSQL details")
			}
		})
	}
}

// Run against a test broker. All test messages stay in an exclusive queue.
func TestQueueProbeIsolation(t *testing.T) {
	url := os.Getenv("TEST_AMQP_URL")
	if url == "" {
		t.Skip("set TEST_AMQP_URL for RabbitMQ integration")
	}
	s := &Service{cfg: Config{AMQP: url}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := s.dial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	publisher, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := publisher.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = s.watchQueue(ctx, "missing-"+uuid.NewString())
	var brokerErr *amqp.Error
	if !errors.As(err, &brokerErr) || brokerErr.Code != 404 {
		t.Fatalf("expected 404, got %v", err)
	}
	if err = publisher.PublishWithContext(ctx, "", q.Name, false, false, amqp.Publishing{Body: []byte("ok")}); err != nil {
		t.Fatal(err)
	}
	msg, ok, err := publisher.Get(q.Name, true)
	if err != nil || !ok || string(msg.Body) != "ok" {
		t.Fatalf("publisher failed after monitoring 404: %v, received %v", err, ok)
	}
}

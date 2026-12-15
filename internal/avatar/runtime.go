package avatar

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"github.com/XSAM/otelsql"
	"go.opentelemetry.io/otel/trace"
	"image"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	amqp "github.com/rabbitmq/amqp091-go"
)

//go:embed migrations/001.sql
var schema string

const bucket = "avatars"

type objects struct{ client *minio.Client }

func (o objects) check(ctx context.Context) bool {
	ctx, span := begin(ctx, "s3.check", trace.SpanKindClient)
	defer span.End()

	ok, err := o.client.BucketExists(ctx, bucket)
	return ok && err == nil
}
func (o objects) put(ctx context.Context, key string, b []byte, mime string) error {
	ctx, span := begin(ctx, "s3.put", trace.SpanKindClient)
	defer span.End()

	_, err := o.client.PutObject(ctx, bucket, key, bytes.NewReader(b), int64(len(b)), minio.PutObjectOptions{ContentType: mime})
	return err
}
func (o objects) get(ctx context.Context, key string) ([]byte, error) {
	ctx, span := begin(ctx, "s3.get", trace.SpanKindClient)
	defer span.End()

	f, err := o.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, limit+1))
}
func (o objects) remove(ctx context.Context, key string) error {
	ctx, span := begin(ctx, "s3.remove", trace.SpanKindClient)
	defer span.End()

	return o.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{})
}

// Run connects to the configured PostgreSQL, S3 and RabbitMQ services.
// A worker consumes jobs while the API process dispatches pending work.
func Run(worker bool) error {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	shutdown, err := telemetry(life, worker)
	if err != nil {
		return err
	}
	defer shutdown()
	db, err := otelsql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT pg_advisory_xact_lock(457311)"); err != nil {
		return err
	}
	if _, err = tx.Exec(schema); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s, err := minio.New(os.Getenv("S3_HOST"), &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("S3_USER"), os.Getenv("S3_PASS"), ""), Secure: os.Getenv("S3_TLS") == "true"})
	if err != nil {
		return err
	}
	store := objects{s}
	if !store.check(ctx) {
		if err = s.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil && !store.check(ctx) {
			return err
		}
	}
	conn, err := amqp.Dial(os.Getenv("AMQP_URL"))
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err = ch.ExchangeDeclare(bucket, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err = ch.QueueDeclare(bucket, true, false, false, false, nil); err != nil {
		return err
	}
	if err = ch.QueueBind(bucket, "work", bucket, false, nil); err != nil {
		return err
	}
	a := app{db, store, func() bool { return !conn.IsClosed() && !ch.IsClosed() }}
	if worker {
		if err = ch.Qos(1, 0, false); err != nil {
			return err
		}
		jobs, err := ch.Consume(bucket, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		for job := range jobs {
			tp, _ := job.Headers["traceparent"].(string)
			jobCtx, span := begin(resume(ctx, tp), "avatars consume", trace.SpanKindConsumer)
			logger := slog.With("trace_id", span.SpanContext().TraceID().String(), "message_id", job.MessageId)
			if err = a.process(jobCtx, string(job.Body)); err != nil {
				span.RecordError(err)
				logger.Error("processing failed", "error", err)
			} else {
				logger.Info("job processed")
			}
			span.End()
			// The database retains unfinished jobs until the next retry.
			if err = job.Ack(false); err != nil {
				return err
			}
		}
		return errors.New("delivery channel closed")
	}
	if err = ch.Confirm(false); err != nil {
		return err
	}
	srv := http.Server{Addr: ":8080", Handler: a.routes(), ReadTimeout: 30 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		var collected time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !a.brokerOK() {
					srv.Close()
					return
				}
				if time.Since(collected) > 5*time.Second {
					collected = time.Now()
					connections.Set(float64(db.Stats().OpenConnections))
					if q, err := ch.QueueInspect(bucket); err == nil {
						depth.Set(float64(q.Messages))
					}
					var sum float64
					if db.QueryRowContext(ctx, "SELECT COALESCE(SUM(bytes),0) FROM avatars WHERE deleted_at IS NULL").Scan(&sum) == nil {
						storageBytes.Set(sum)
					}
				}
				for range 20 {
					if err := a.dispatch(ctx, ch); err != nil {
						if !errors.Is(err, sql.ErrNoRows) {
							slog.Error("dispatch failed", "error", err)
						}
						break
					}
				}
			}
		}
	}()
	return srv.ListenAndServe()
}

// Claim one due row. Expiring leases cover broker failures and worker crashes.
func (a *app) dispatch(ctx context.Context, ch *amqp.Channel) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var id, status, tp string
	var attempts int
	err := a.db.QueryRowContext(ctx, `UPDATE avatars SET attempts=attempts+1,
 retry_at=now()+make_interval(secs=>least(300,power(2,least(attempts+2,9))::int))
 WHERE id=(SELECT id FROM avatars WHERE status IN ('processing','deleting') AND retry_at<=now()
 ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id,status,attempts,trace_parent`).Scan(&id, &status, &attempts, &tp)
	if err != nil {
		return err
	}
	ctx, span := begin(resume(ctx, tp), "avatars publish", trace.SpanKindProducer)
	defer span.End()
	msg := amqp.Publishing{Headers: amqp.Table{"traceparent": parent(ctx)}, MessageId: fmt.Sprintf("%s:%s:%d", id, status, attempts), Type: status, Body: []byte(id), DeliveryMode: amqp.Persistent}
	ack, err := ch.PublishWithDeferredConfirmWithContext(ctx, bucket, "work", false, false, msg)
	if err != nil {
		return err
	}
	ok, err := ack.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("publish rejected")
	}
	return nil
}
func (a *app) process(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	if err = tx.QueryRowContext(ctx, "SELECT status FROM avatars WHERE id=$1 FOR UPDATE", id).Scan(&state); err != nil {
		return err
	}
	switch state {
	case "deleting":
		for _, key := range []string{id, id + "/100x100", id + "/300x300"} {
			if err = a.files.remove(ctx, key); err != nil {
				return err
			}
		}
		state = "deleted"
	case "processing":
		b, err := a.files.get(ctx, id)
		if err != nil {
			return err
		}
		src, _, err := image.Decode(bytes.NewReader(b))
		if err != nil {
			return err
		}
		for i, n := range []int{100, 300} {
			data, err := thumb(src, n)
			if err != nil {
				return err
			}
			if err = a.files.put(ctx, id+"/"+sizes[i], data, "image/jpeg"); err != nil {
				return err
			}
		}
		state = "completed"
	default:
		return nil
	}
	if _, err = tx.ExecContext(ctx, "UPDATE avatars SET status=$2,updated_at=now() WHERE id=$1", id, state); err != nil {
		return err
	}
	return tx.Commit()
}

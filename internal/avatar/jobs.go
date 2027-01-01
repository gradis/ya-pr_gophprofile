package avatar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"

	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
)

// Nine exponential waits (2 through 512 seconds) span just over 17 minutes.
const maxAttempts = 10

var (
	errPublish      = errors.New("publish")
	errInvalidImage = errors.New("invalid image")
)

const queue = "avatars"

type publisher interface {
	publish(context.Context, amqp.Publishing) error
}
type channelPublisher struct{ ch *amqp.Channel }

func (p channelPublisher) publish(ctx context.Context, msg amqp.Publishing) error {
	ack, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, queue, "work", false, false, msg)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}
	if ack == nil {
		return errors.New("publisher confirms disabled")
	}
	ok, err := ack.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("confirm: %w", err)
	}
	if !ok {
		return errors.New("publish rejected")
	}
	return nil
}

// A short lease covers a crash before confirmation. Confirmed deliveries wait
// in the durable queue until claimed. Only processing failures spend attempts.
func (a *app) dispatch(ctx context.Context, p publisher) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var id, tp string
	var state status
	token := uuid.NewString()
	err := a.db.QueryRow(ctx, `UPDATE avatars SET token=$1,working_until=NULL,retry_at=now()+interval '30 seconds'
 WHERE id=(SELECT id FROM avatars WHERE status IN ('processing','deleting') AND retry_at<=now()
 ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id::text,status,trace_parent`, token).Scan(&id, &state, &tp)
	if err != nil {
		return fmt.Errorf("reserve job: %w", err)
	}
	ctx, span := begin(resume(ctx, tp), "avatars publish", trace.SpanKindProducer)
	defer span.End()
	msg := amqp.Publishing{Headers: messageHeaders(ctx), MessageId: token, Type: string(state), Body: []byte(id), DeliveryMode: amqp.Persistent}
	if err = p.publish(ctx, msg); err != nil {
		recordFailure(span, err)
		return fmt.Errorf("%w %s: %w", errPublish, id, err)
	}
	// A fast worker may have claimed or even completed this job already.
	_, err = a.db.Exec(ctx, "UPDATE avatars SET retry_at='infinity' WHERE id=$1 AND token=$2 AND working_until IS NULL", id, token)
	if err != nil {
		return fmt.Errorf("mark queued %s: %w", id, err)
	}
	return nil
}

func rejected(err error) bool { return errors.Is(err, errInvalidImage) || errors.Is(err, errOversize) }

func (a *app) process(ctx context.Context, id, token string) (resultErr error) {
	start := time.Now()
	outcome := "duplicate"
	defer func() {
		if resultErr != nil {
			outcome = "error"
		}
		jobsTotal.WithLabelValues(outcome).Inc()
		jobTime.Observe(time.Since(start).Seconds())
	}()
	var state status
	var attempts int
	err := a.db.QueryRow(ctx, `UPDATE avatars SET working_until=now()+interval '45 seconds',retry_at=now()+interval '45 seconds'
 WHERE id=$1 AND token=$2 AND working_until IS NULL AND status IN ('processing','deleting')
 RETURNING status,attempts`, id, token).Scan(&state, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("claim %s: %w", id, err)
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	next, workErr := a.transform(work, id, state)
	cancel()
	outcome = string(next)
	if workErr != nil {
		attempts++
		if rejected(workErr) {
			next = failed
			outcome = "rejected"
			a.logger.InfoContext(ctx, "job rejected", "id", id, "status", outcome, "reason", workErr.Error())
		} else {
			next = state
			outcome = "retry"
			if attempts >= maxAttempts {
				next = failed
				outcome = "failed"
			}
			a.logger.ErrorContext(ctx, "job failed", "id", id, "attempt", attempts, "status", outcome, "error", workErr)
		}
	}
	// DELETE invalidates the token. Never restore a deleted avatar.
	tag, err := a.db.Exec(ctx, `UPDATE avatars SET status=$3,attempts=$4,token=NULL,working_until=NULL,updated_at=now(),
 retry_at=now()+make_interval(secs=>power(2,$4::integer)::integer)
 WHERE id=$1 AND token=$2 AND status=$5`, id, token, next, attempts, state)
	if err != nil {
		return fmt.Errorf("finish %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		outcome = "superseded"
	}
	if tag.RowsAffected() == 0 && state == processing {
		_, err = a.db.Exec(ctx, "UPDATE avatars SET retry_at=now(),working_until=NULL WHERE id=$1 AND status='deleting' AND token IS NULL", id)
		if err != nil {
			return fmt.Errorf("release deletion %s: %w", id, err)
		}
	}
	return nil
}

func (a *app) transform(ctx context.Context, id string, state status) (outcome status, resultErr error) {
	ctx, span := begin(ctx, "avatars transform", trace.SpanKindInternal)
	defer func() { recordFailure(span, resultErr); span.End() }()
	if state == deleting {
		keys := []string{id}
		for _, size := range sizes {
			keys = append(keys, id+"/"+size.name)
		}
		for _, key := range keys {
			if err := a.files.remove(ctx, key); err != nil {
				return state, fmt.Errorf("remove %s: %w", key, err)
			}
		}
		return deleted, nil
	}
	b, err := a.files.get(ctx, id)
	if err != nil {
		return state, fmt.Errorf("read %s: %w", id, err)
	}
	if _, _, err = parse(b); err != nil {
		return state, fmt.Errorf("%w: validate %s: %w", errInvalidImage, id, err)
	}
	src, _, err := image.Decode(bytes.NewReader(b))
	if err != nil {
		return state, fmt.Errorf("%w: decode %s: %w", errInvalidImage, id, err)
	}
	for _, size := range sizes {
		data, err := thumb(src, size.side)
		if err != nil {
			return state, fmt.Errorf("resize %s: %w", id, err)
		}
		key := id + "/" + size.name
		if err = a.files.put(ctx, key, data, "image/jpeg"); err != nil {
			return state, fmt.Errorf("store %s: %w", key, err)
		}
	}
	return completed, nil
}

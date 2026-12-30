package avatar

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

func (s *Service) dial(ctx context.Context) (*amqp.Connection, error) {
	return amqp.DialConfig(s.cfg.AMQP, amqp.Config{Dial: func(network, address string) (net.Conn, error) {
		d := net.Dialer{Timeout: 2 * time.Second}
		c, err := d.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if err = c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			_ = c.Close()
			return nil, err
		}
		return c, nil
	}})
}

func (s *Service) probe(ctx context.Context) error {
	return probeBroker(s.dial(ctx))
}

type probeConnection interface {
	CloseDeadline(time.Time) error
}

func probeBroker(c probeConnection, err error) error {
	if err != nil {
		return fmt.Errorf("AMQP probe: %w", err)
	}
	if err = c.CloseDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		slog.Warn("close AMQP probe", "error", err)
	}
	return nil
}

type session func(context.Context, *amqp.Channel) error

func (s *Service) connect(ctx context.Context, run session) error {
	c, err := s.dial(ctx)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = c.CloseDeadline(time.Now().Add(time.Second)) }()
	ch, err := c.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	if err = ch.ExchangeDeclare(queue, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange: %w", err)
	}
	if _, err = ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue: %w", err)
	}
	if err = ch.QueueBind(queue, "work", queue, false, nil); err != nil {
		return fmt.Errorf("bind queue: %w", err)
	}
	return run(ctx, ch)
}

func (s *Service) reconnect(ctx context.Context, run session) error {
	for ctx.Err() == nil {
		err := s.connect(ctx, run)
		if ctx.Err() != nil {
			return nil
		}
		slog.Error("AMQP reconnect", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(2 * time.Second):
		}
	}
	return nil
}

func (s *Service) Worker(ctx context.Context) error { return s.reconnect(ctx, s.consume) }

func (s *Service) consume(ctx context.Context, ch *amqp.Channel) error {
	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	jobs, err := ch.ConsumeWithContext(ctx, queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case job, ok := <-jobs:
			if !ok {
				return errors.New("delivery channel closed")
			}
			// Finish the in-flight delivery before closing the connection.
			jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 38*time.Second)
			tp, _ := job.Headers["traceparent"].(string)
			jobCtx, span := begin(resume(jobCtx, tp), "avatars consume", trace.SpanKindConsumer)
			err = s.process(jobCtx, string(job.Body), job.MessageId)
			if err != nil {
				recordFailure(span, err)
			}
			slog.Info("delivery handled", "message_id", job.MessageId, "trace_id", span.SpanContext().TraceID().String(), "error", err)
			span.End()
			cancel()
			if err != nil {
				return fmt.Errorf("process delivery: %w", err)
			}
			if err = job.Ack(false); err != nil {
				return fmt.Errorf("ack %s: %w", job.MessageId, err)
			}
		}
	}
	return nil
}

func (s *Service) publish(ctx context.Context, ch *amqp.Channel) error {
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable confirmations: %w", err)
	}
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	var collected time.Time
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return nil
		case cause := <-closed:
			if cause != nil {
				return fmt.Errorf("publisher closed: %w", cause)
			}
			return errors.New("publisher closed")
		case <-ticker.C:
			if time.Since(collected) > 5*time.Second {
				collected = time.Now()
				connections.Set(float64(s.pool.Stat().TotalConns()))
				if q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err == nil {
					depth.Set(float64(q.Messages))
				}
				var sum float64
				if err := s.db.QueryRow(ctx, "SELECT COALESCE(SUM(bytes),0) FROM avatars WHERE deleted_at IS NULL").Scan(&sum); err == nil {
					storageBytes.Set(sum)
				}
			}
			if err := s.dispatchBatch(ctx, channelPublisher{ch}); err != nil {
				return err
			}
		}
	}
}

// Only delivery errors invalidate the AMQP session. Retry database failures
// on the next tick without rebuilding the channel and its topology.
func (a *app) dispatchBatch(ctx context.Context, p publisher) error {
	for range 20 {
		err := a.dispatch(ctx, p)
		switch {
		case err == nil:
			continue
		case errors.Is(err, errPublish):
			return err
		case errors.Is(err, pgx.ErrNoRows), ctx.Err() != nil:
			return nil
		default:
			slog.Error("dispatch database operation", "error", err)
			return nil
		}
	}
	return nil
}

func (s *Service) Server(ctx context.Context) error {
	srv := http.Server{Addr: s.cfg.Addr, Handler: s.routes(), ReadTimeout: 30 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 60 * time.Second}
	group, life := errgroup.WithContext(ctx)
	group.Go(func() error { return s.reconnect(life, s.publish) })
	group.Go(func() error {
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		<-life.Done()
		stop, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if err := srv.Shutdown(stop); err != nil {
			return errors.Join(err, srv.Close())
		}
		return nil
	})
	return group.Wait()
}

package avatar

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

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
	c, err := s.dial(ctx)
	return s.probeBroker(ctx, c, err)
}

type probeConnection interface {
	CloseDeadline(time.Time) error
}

func (a *app) probeBroker(ctx context.Context, c probeConnection, err error) error {
	if err != nil {
		return fmt.Errorf("AMQP probe: %w", err)
	}
	if err = c.CloseDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		a.logger.WarnContext(ctx, "close AMQP probe", "error", err)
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
		s.logger.ErrorContext(ctx, "AMQP reconnect", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(2 * time.Second):
		}
	}
	return nil
}

func (s *Service) Worker(ctx context.Context) error {
	// Expose a zero baseline so the first failure is visible to increase().
	for _, outcome := range []string{"completed", "deleted", "retry", "rejected", "failed", "error"} {
		jobsTotal.WithLabelValues(outcome)
	}
	mux := http.NewServeMux()
	registry := prometheus.NewRegistry()
	registry.MustRegister(jobsTotal, jobTime, drops, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	return s.serve(ctx, ":9091", mux, s.consume)
}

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

			jobCtx, span := begin(messageContext(jobCtx, job.Headers), "avatars consume", trace.SpanKindConsumer)
			err = s.process(jobCtx, string(job.Body), job.MessageId)
			if err != nil {
				recordFailure(span, err)
			}
			s.logger.InfoContext(jobCtx, "delivery handled", "message_id", job.MessageId, "error", err)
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
			a.logger.ErrorContext(ctx, "dispatch database operation", "error", err)
			return nil
		}
	}
	return nil
}

func (s *Service) Server(ctx context.Context) error {
	group, life := errgroup.WithContext(ctx)
	group.Go(func() error { return s.collectDB(life) })
	group.Go(func() error { return s.collectQueue(life) })
	group.Go(func() error { return s.serve(life, s.cfg.Addr, s.routes(), s.publish) })
	return group.Wait()
}

func (s *Service) collectQueue(ctx context.Context) error {
	for ctx.Err() == nil {
		err := s.watchQueue(ctx, queue)
		if ctx.Err() != nil {
			break
		}
		// A failed probe means unknown depth, not an empty queue.
		depth.Set(math.NaN())
		s.logger.WarnContext(ctx, "queue depth unavailable", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}

// Passive inspection can close its channel on 403/404. Keep a dedicated
// connection and never declare or bind topology on behalf of monitoring.
func (s *Service) watchQueue(ctx context.Context, name string) error {
	c, err := s.dial(ctx)
	if err != nil {
		return err
	}
	closeConn := func() { _ = c.CloseDeadline(time.Now().Add(time.Second)) }
	stop := context.AfterFunc(ctx, closeConn)
	defer func() {
		if stop() {
			closeConn()
		}
	}()
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
		if err != nil {
			return err
		}
		depth.Set(float64(q.Messages))
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *Service) collectDB(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		connections.Set(float64(s.pool.Stat().TotalConns()))
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		var sum float64
		err := s.db.QueryRow(query, "SELECT COALESCE(SUM(bytes),0) FROM avatars WHERE deleted_at IS NULL").Scan(&sum)
		cancel()
		if err == nil {
			storageBytes.Set(sum)
		} else if ctx.Err() == nil {
			s.logger.WarnContext(ctx, "storage metric unavailable", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *Service) serve(ctx context.Context, addr string, handler http.Handler, run session) error {
	srv := http.Server{Addr: addr, Handler: handler, ReadTimeout: 30 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 60 * time.Second}
	group, life := errgroup.WithContext(ctx)
	group.Go(func() error { return s.reconnect(life, run) })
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

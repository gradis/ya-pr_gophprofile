package avatar

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
)

type fakePublisher struct {
	calls int
	err   error
	msg   amqp.Publishing
}

func (f *fakePublisher) publish(_ context.Context, msg amqp.Publishing) error {
	f.calls++
	f.msg = msg
	return f.err
}

func TestDispatch(t *testing.T) {
	for _, name := range []string{"empty", "rejected", "confirmed"} {
		t.Run(name, func(t *testing.T) {
			a, m := setup(t)
			p := &fakePublisher{}
			m.row = nil
			m.update = nil
			if name == "empty" {
				if err := a.dispatch(t.Context(), p); !errors.Is(err, pgx.ErrNoRows) || p.calls != 0 {
					t.Fatal(err)
				}
				return
			}
			m.row = []any{id, processing, ""}
			if name == "rejected" {
				p.err = errors.New("rejected")
			}
			err := a.dispatch(t.Context(), p)
			if (m.update != nil) != (name == "confirmed") {
				t.Fatal(m.update)
			}
			if !errors.Is(err, p.err) || p.calls != 1 || string(p.msg.Body) != id || p.msg.MessageId == "" || p.msg.DeliveryMode != amqp.Persistent {
				t.Fatal(err, p)
			}
		})
	}
}

func TestWorker(t *testing.T) {
	a, m := setup(t)
	files := a.files.(mem)
	files[id] = sample(t)
	run := func(before, after status, attempts int) {
		t.Helper()
		m.row = nil
		m.update = nil
		if after != "" {
			m.row = []any{before, attempts}
			if after == processing || after == failed {
				attempts++
			}
		}
		if err := a.process(t.Context(), id, "token"); err != nil {
			t.Fatal(err)
		}
		if after != "" && !reflect.DeepEqual(m.update, []any{id, "token", after, attempts, before}) {
			t.Fatal(m.update)
		}
		if after == "" && m.update != nil {
			t.Fatal("duplicate processed")
		}
	}
	run(processing, completed, 0)
	run(completed, "", 0)
	for _, size := range sizes {
		d, mime, err := parse(files[id+"/"+size.name])
		if err != nil || mime != "image/jpeg" || d.Width != size.side || d.Height != size.side {
			t.Fatal(d, mime, err)
		}
	}
	run(deleting, deleted, 0)
	if len(files) != 0 {
		t.Fatal("not deleted")
	}
	run(processing, processing, 0)
	run(processing, failed, maxAttempts-1)
}

func TestObjectLimit(t *testing.T) {
	if _, err := readObject(bytes.NewReader(make([]byte, limit+1))); !errors.Is(err, errOversize) {
		t.Fatal(err)
	}
}

func TestConfig(t *testing.T) {
	for k, v := range map[string]string{"S3_HOST": "localhost", "S3_USER": "test", "S3_PASS": "test", "DATABASE_URL": "postgres://localhost", "AMQP_URL": "amqp://localhost", "S3_TLS": "true", "HTTP_ADDR": ":8080", "S3_BUCKET": "avatars"} {
		t.Setenv(k, v)
	}
	if c, err := LoadConfig(); err != nil || !c.TLS {
		t.Fatal(c, err)
	}
	t.Setenv("S3_TLS", "invalid")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("invalid TLS")
	}
	t.Setenv("S3_TLS", "false")
	t.Setenv("S3_PASS", "")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("empty password")
	}
}

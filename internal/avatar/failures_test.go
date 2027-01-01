package avatar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCanceledRequest(t *testing.T) {
	var logs bytes.Buffer
	a, _ := setup(t)
	a.logger = slog.New(slog.NewTextHandler(&logs, nil))
	w := httptest.NewRecorder()
	a.problem(t.Context(), w, "read avatar", fmt.Errorf("database: %w", context.Canceled))
	if w.Code != http.StatusRequestTimeout || logs.Len() != 0 {
		t.Fatalf("status=%d logs=%s", w.Code, logs.String())
	}
}

type slowClose struct{ called bool }

func (c *slowClose) CloseDeadline(time.Time) error { c.called = true; return context.DeadlineExceeded }

func TestProbeBroker(t *testing.T) {
	a, _ := setup(t)
	c := &slowClose{}
	if err := a.probeBroker(t.Context(), c, nil); err != nil || !c.called {
		t.Fatalf("probe failed after handshake: %v", err)
	}
	if err := a.probeBroker(t.Context(), nil, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dial error lost: %v", err)
	}
}

func TestDispatchSession(t *testing.T) {
	a, db := setup(t)
	p := &fakePublisher{}
	db.err = errors.New("reserve failed")
	if err := a.dispatchBatch(t.Context(), p); err != nil || p.calls != 0 {
		t.Fatalf("reserve: %v calls=%d", err, p.calls)
	}
	db.err = nil
	db.row = []any{id, processing, ""}
	db.execErr = errors.New("mark queued failed")
	if err := a.dispatchBatch(t.Context(), p); err != nil || p.calls != 1 {
		t.Fatalf("mark queued: %v calls=%d", err, p.calls)
	}
	db.execErr = nil
	p.err = errors.New("confirmation lost")
	if err := a.dispatchBatch(t.Context(), p); !errors.Is(err, errPublish) || !errors.Is(err, p.err) || p.calls != 2 {
		t.Fatalf("publish: %v calls=%d", err, p.calls)
	}
}

type unavailable struct{ mem }

func (unavailable) get(context.Context, string) ([]byte, error) { return nil, context.DeadlineExceeded }

func TestFailurePolicy(t *testing.T) {
	png := sample(t)
	truncated := png[:len(png)-12]
	if _, _, err := parse(truncated); err != nil {
		t.Fatal("fixture must pass header check")
	}
	for _, tc := range []struct {
		name     string
		files    storage
		attempts int
		want     status
	}{
		{"invalid header", mem{id: []byte("bad")}, 0, failed},
		{"invalid body", mem{id: truncated}, 0, failed},
		{"temporary outage", unavailable{}, 4, processing},
		{"retry exhausted", unavailable{}, maxAttempts - 1, failed},
		{"storage recovered", mem{id: png}, 5, completed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, db := setup(t)
			a.files = tc.files
			db.row = []any{processing, tc.attempts}
			if err := a.process(t.Context(), id, "token"); err != nil {
				t.Fatal(err)
			}
			attempts := tc.attempts
			if tc.want != completed {
				attempts++
			}
			if len(db.update) != 5 || db.update[2] != tc.want || db.update[3] != attempts {
				t.Fatalf("update=%v", db.update)
			}
		})
	}
}

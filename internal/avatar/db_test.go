package avatar

import (
	"context"
	"log/slog"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type stubDB struct {
	row          []any
	err, execErr error
	args, update []any
}
type resultRows struct {
	pgx.Rows
	values []any
	err    error
	done   bool
}

func (r *resultRows) Close() {}

func (r *resultRows) Next() bool {
	if r.done || len(r.values) == 0 {
		return false
	}
	r.done = true
	return true
}

func (r *resultRows) Err() error { return r.err }

func (r *resultRows) Scan(dst ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(r.values) == 0 {
		return pgx.ErrNoRows
	}
	for i, v := range dst {
		reflect.ValueOf(v).Elem().Set(reflect.ValueOf(r.values[i]))
	}
	return nil
}

func (d *stubDB) Ping(context.Context) error { return nil }

func (d *stubDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	d.args = args
	return &resultRows{values: d.row, err: d.err}
}

func (d *stubDB) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	d.args = args
	return &resultRows{values: d.row}, d.err
}

func (d *stubDB) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	d.update = args
	return pgconn.NewCommandTag("UPDATE 1"), d.execErr
}

func setup(t *testing.T) (*app, *stubDB) {
	t.Helper()
	m := &stubDB{}
	return &app{slog.New(slog.DiscardHandler), m, mem{}, func(context.Context) error { return nil }}, m
}

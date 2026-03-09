package pgqueue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mickamy/pgqueue"
)

type stubRow struct {
	scanFn func(dest ...any) error
}

func (s *stubRow) Scan(dest ...any) error {
	return s.scanFn(dest...)
}

type stubQuerier struct {
	execFn     func(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	queryRowFn func(ctx context.Context, sql string, args ...any) pgx.Row
}

func (s *stubQuerier) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return s.execFn(ctx, sql, arguments...)
}

func (s *stubQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRowFn(ctx, sql, args...)
}

func newSuccessQuerier(t *testing.T) *stubQuerier {
	t.Helper()
	now := time.Now()
	return &stubQuerier{
		execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag(""), nil
		},
		queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
			return &stubRow{
				scanFn: func(dest ...any) error {
					*mustAs[*int64](t, dest[0]) = 1
					*mustAs[*string](t, dest[1]) = mustAs[string](t, args[0])
					*mustAs[*[]byte](t, dest[2]) = mustAs[[]byte](t, args[1])
					*mustAs[*pgqueue.JobState](t, dest[3]) = mustAs[pgqueue.JobState](t, args[2])
					*mustAs[*time.Time](t, dest[4]) = mustAs[time.Time](t, args[3])
					*mustAs[*int](t, dest[5]) = 0
					*mustAs[*int](t, dest[6]) = mustAs[int](t, args[4])
					*mustAs[**string](t, dest[7]) = mustAs[*string](t, args[5])
					*mustAs[**string](t, dest[8]) = nil
					*mustAs[*time.Time](t, dest[9]) = now
					*mustAs[*time.Time](t, dest[10]) = now
					return nil
				},
			}
		},
	}
}

func TestClientEnqueue(t *testing.T) {
	t.Parallel()

	t.Run("default options", func(t *testing.T) {
		t.Parallel()

		q := newSuccessQuerier(t)
		client := pgqueue.NewClient(q)

		job, err := client.Enqueue(t.Context(), "email", []byte(`{"to":"a@b.com"}`))
		if err != nil {
			t.Fatalf("Enqueue() error = %v", err)
		}

		if job.ID != 1 {
			t.Errorf("ID = %d, want 1", job.ID)
		}
		if job.Queue != "email" {
			t.Errorf("Queue = %q, want %q", job.Queue, "email")
		}
		if string(job.Payload) != `{"to":"a@b.com"}` {
			t.Errorf("Payload = %q, want %q", job.Payload, `{"to":"a@b.com"}`)
		}
		if job.State != pgqueue.JobStatePending {
			t.Errorf("State = %q, want %q", job.State, pgqueue.JobStatePending)
		}
		if job.MaxRetries != 3 {
			t.Errorf("MaxRetries = %d, want 3", job.MaxRetries)
		}
		if job.UniqueKey != nil {
			t.Errorf("UniqueKey = %v, want nil", job.UniqueKey)
		}
	})

	t.Run("with options", func(t *testing.T) {
		t.Parallel()

		q := newSuccessQuerier(t)
		client := pgqueue.NewClient(q)

		scheduled := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
		job, err := client.Enqueue(t.Context(), "report",
			[]byte(`{}`),
			pgqueue.WithRunAt(scheduled),
			pgqueue.WithMaxRetries(5),
			pgqueue.WithUniqueKey("daily:2026-06-01"),
		)
		if err != nil {
			t.Fatalf("Enqueue() error = %v", err)
		}

		if !job.RunAt.Equal(scheduled) {
			t.Errorf("RunAt = %v, want %v", job.RunAt, scheduled)
		}
		if job.MaxRetries != 5 {
			t.Errorf("MaxRetries = %d, want 5", job.MaxRetries)
		}
		if job.UniqueKey == nil || *job.UniqueKey != "daily:2026-06-01" {
			t.Errorf("UniqueKey = %v, want %q", job.UniqueKey, "daily:2026-06-01")
		}
	})

	t.Run("query error", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("unique violation")
		q := &stubQuerier{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), nil
			},
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &stubRow{
					scanFn: func(_ ...any) error {
						return queryErr
					},
				}
			},
		}
		client := pgqueue.NewClient(q)

		_, err := client.Enqueue(t.Context(), "email", []byte(`{}`))
		if err == nil {
			t.Fatal("Enqueue() error = nil, want error")
		}
		if !errors.Is(err, queryErr) {
			t.Errorf("Enqueue() error = %v, want wrapping %v", err, queryErr)
		}
	})
}

func TestClientEnqueueTx(t *testing.T) {
	t.Parallel()

	q := newSuccessQuerier(t)
	tx := newSuccessQuerier(t)
	client := pgqueue.NewClient(q)

	job, err := client.EnqueueTx(t.Context(), tx, "webhook", []byte(`{"url":"https://example.com"}`))
	if err != nil {
		t.Fatalf("EnqueueTx() error = %v", err)
	}

	if job.Queue != "webhook" {
		t.Errorf("Queue = %q, want %q", job.Queue, "webhook")
	}
}

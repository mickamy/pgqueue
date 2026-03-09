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
					id := dest[0].(*int64)
					queue := dest[1].(*string)
					payload := dest[2].(*[]byte)
					state := dest[3].(*pgqueue.JobState)
					runAt := dest[4].(*time.Time)
					attempts := dest[5].(*int)
					maxRetries := dest[6].(*int)
					uniqueKey := dest[7].(**string)
					lastError := dest[8].(**string)
					createdAt := dest[9].(*time.Time)
					updatedAt := dest[10].(*time.Time)

					*id = 1
					*queue = args[0].(string)
					*payload = args[1].([]byte)
					*state = args[2].(pgqueue.JobState)
					*runAt = args[3].(time.Time)
					*attempts = 0
					*maxRetries = args[4].(int)
					*uniqueKey = args[5].(*string)
					*lastError = nil
					*createdAt = now
					*updatedAt = now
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

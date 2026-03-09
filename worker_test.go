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

func TestNotifyChannel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		queue string
		want  string
	}{
		{"email", "pgqueue_email"},
		{"webhook", "pgqueue_webhook"},
		{"report_daily", "pgqueue_report_daily"},
	}

	for _, tt := range tests {
		t.Run(tt.queue, func(t *testing.T) {
			t.Parallel()
			if got := pgqueue.NotifyChannel(tt.queue); got != tt.want {
				t.Errorf("NotifyChannel(%q) = %q, want %q", tt.queue, got, tt.want)
			}
		})
	}
}

func TestRetryDelay(t *testing.T) {
	t.Parallel()

	base := 1 * time.Second
	tests := []struct {
		name     string
		attempts int
		want     time.Duration
	}{
		{"zero attempts", 0, 1 * time.Second},
		{"first attempt", 1, 1 * time.Second},
		{"second attempt", 2, 2 * time.Second},
		{"third attempt", 3, 4 * time.Second},
		{"fourth attempt", 4, 8 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := pgqueue.RetryDelay(base, tt.attempts); got != tt.want {
				t.Errorf("RetryDelay(%v, %d) = %v, want %v", base, tt.attempts, got, tt.want)
			}
		})
	}
}

func TestDequeueOne(t *testing.T) {
	t.Parallel()

	t.Run("returns job", func(t *testing.T) {
		t.Parallel()

		now := time.Now()
		q := &stubQuerier{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), nil
			},
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &stubRow{
					scanFn: func(dest ...any) error {
						*dest[0].(*int64) = 42
						*dest[1].(*string) = "email"
						*dest[2].(*[]byte) = []byte(`{"to":"a@b.com"}`)
						*dest[3].(*pgqueue.JobState) = pgqueue.JobStateRunning
						*dest[4].(*time.Time) = now
						*dest[5].(*int) = 1
						*dest[6].(*int) = 3
						*dest[7].(**string) = nil
						*dest[8].(**string) = nil
						*dest[9].(*time.Time) = now
						*dest[10].(*time.Time) = now
						return nil
					},
				}
			},
		}

		job, err := pgqueue.DequeueOne(t.Context(), q, "email")
		if err != nil {
			t.Fatalf("DequeueOne() error = %v", err)
		}
		if job == nil {
			t.Fatal("DequeueOne() returned nil job")
		}
		if job.ID != 42 {
			t.Errorf("ID = %d, want 42", job.ID)
		}
		if job.Queue != "email" {
			t.Errorf("Queue = %q, want %q", job.Queue, "email")
		}
		if job.State != pgqueue.JobStateRunning {
			t.Errorf("State = %q, want %q", job.State, pgqueue.JobStateRunning)
		}
	})

	t.Run("no rows returns nil", func(t *testing.T) {
		t.Parallel()

		q := &stubQuerier{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), nil
			},
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &stubRow{
					scanFn: func(_ ...any) error {
						return pgx.ErrNoRows
					},
				}
			},
		}

		job, err := pgqueue.DequeueOne(t.Context(), q, "email")
		if err != nil {
			t.Fatalf("DequeueOne() error = %v", err)
		}
		if job != nil {
			t.Errorf("DequeueOne() = %v, want nil", job)
		}
	})

	t.Run("query error", func(t *testing.T) {
		t.Parallel()

		dbErr := errors.New("connection lost")
		q := &stubQuerier{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), nil
			},
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &stubRow{
					scanFn: func(_ ...any) error {
						return dbErr
					},
				}
			},
		}

		_, err := pgqueue.DequeueOne(t.Context(), q, "email")
		if err == nil {
			t.Fatal("DequeueOne() error = nil, want error")
		}
		if !errors.Is(err, dbErr) {
			t.Errorf("DequeueOne() error = %v, want wrapping %v", err, dbErr)
		}
	})
}

func TestCompleteJob(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		exec := &stubExecutor{
			execFn: func(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
				state := args[0].(pgqueue.JobState)
				if state != pgqueue.JobStateCompleted {
					t.Errorf("state = %q, want %q", state, pgqueue.JobStateCompleted)
				}
				id := args[1].(int64)
				if id != 42 {
					t.Errorf("id = %d, want 42", id)
				}
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		if err := pgqueue.CompleteJob(t.Context(), exec, 42); err != nil {
			t.Fatalf("CompleteJob() error = %v", err)
		}
	})

	t.Run("exec error", func(t *testing.T) {
		t.Parallel()

		dbErr := errors.New("connection lost")
		exec := &stubExecutor{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), dbErr
			},
		}

		err := pgqueue.CompleteJob(t.Context(), exec, 42)
		if !errors.Is(err, dbErr) {
			t.Errorf("CompleteJob() error = %v, want wrapping %v", err, dbErr)
		}
	})
}

func TestFailJob(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		retryAt := time.Now().Add(2 * time.Second)
		handlerErr := errors.New("temporary failure")

		exec := &stubExecutor{
			execFn: func(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
				state := args[0].(pgqueue.JobState)
				if state != pgqueue.JobStatePending {
					t.Errorf("state = %q, want %q", state, pgqueue.JobStatePending)
				}
				lastError := args[2].(string)
				if lastError != "temporary failure" {
					t.Errorf("last_error = %q, want %q", lastError, "temporary failure")
				}
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		if err := pgqueue.FailJob(t.Context(), exec, 42, retryAt, handlerErr); err != nil {
			t.Fatalf("FailJob() error = %v", err)
		}
	})
}

func TestMarkDead(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		handlerErr := errors.New("permanent failure")

		exec := &stubExecutor{
			execFn: func(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
				state := args[0].(pgqueue.JobState)
				if state != pgqueue.JobStateDead {
					t.Errorf("state = %q, want %q", state, pgqueue.JobStateDead)
				}
				lastError := args[1].(string)
				if lastError != "permanent failure" {
					t.Errorf("last_error = %q, want %q", lastError, "permanent failure")
				}
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		if err := pgqueue.MarkDead(t.Context(), exec, 42, handlerErr); err != nil {
			t.Fatalf("MarkDead() error = %v", err)
		}
	})
}

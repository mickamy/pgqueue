package pgqueue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mickamy/pgqueue"
)

type stubExecutor struct {
	execFn func(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

func (s *stubExecutor) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return s.execFn(ctx, sql, arguments...)
}

func TestMigrate(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		exec := &stubExecutor{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if sql == "" {
					t.Error("expected non-empty SQL")
				}
				return pgconn.NewCommandTag(""), nil
			},
		}

		if err := pgqueue.Migrate(t.Context(), exec); err != nil {
			t.Fatalf("Migrate() error = %v, want nil", err)
		}
	})

	t.Run("exec error", func(t *testing.T) {
		t.Parallel()

		execErr := errors.New("connection refused")
		exec := &stubExecutor{
			execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(""), execErr
			},
		}

		err := pgqueue.Migrate(t.Context(), exec)
		if err == nil {
			t.Fatal("Migrate() error = nil, want error")
		}
		if !errors.Is(err, execErr) {
			t.Errorf("Migrate() error = %v, want wrapping %v", err, execErr)
		}
	})
}

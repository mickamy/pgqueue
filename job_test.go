package pgqueue_test

import (
	"testing"
	"time"

	"github.com/mickamy/pgqueue"
)

func TestJobState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		state pgqueue.JobState
		want  string
	}{
		{pgqueue.JobStatePending, "pending"},
		{pgqueue.JobStateRunning, "running"},
		{pgqueue.JobStateCompleted, "completed"},
		{pgqueue.JobStateFailed, "failed"},
		{pgqueue.JobStateDead, "dead"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()
			if got := string(tt.state); got != tt.want {
				t.Errorf("JobState = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEnqueueOptionDefaults(t *testing.T) {
	t.Parallel()

	result := pgqueue.ApplyEnqueueOptions()

	if result.RunAt != (time.Time{}) {
		t.Errorf("default RunAt = %v, want zero value", result.RunAt)
	}
	if result.MaxRetries != 3 {
		t.Errorf("default MaxRetries = %d, want 3", result.MaxRetries)
	}
	if result.UniqueKey != nil {
		t.Errorf("default UniqueKey = %v, want nil", result.UniqueKey)
	}
}

func TestWithRunAt(t *testing.T) {
	t.Parallel()

	scheduled := time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)
	result := pgqueue.ApplyEnqueueOptions(pgqueue.WithRunAt(scheduled))

	if !result.RunAt.Equal(scheduled) {
		t.Errorf("RunAt = %v, want %v", result.RunAt, scheduled)
	}
}

func TestWithMaxRetries(t *testing.T) {
	t.Parallel()

	result := pgqueue.ApplyEnqueueOptions(pgqueue.WithMaxRetries(5))

	if result.MaxRetries != 5 {
		t.Errorf("MaxRetries = %d, want 5", result.MaxRetries)
	}
}

func TestWithUniqueKey(t *testing.T) {
	t.Parallel()

	result := pgqueue.ApplyEnqueueOptions(pgqueue.WithUniqueKey("user:123"))

	if result.UniqueKey == nil {
		t.Fatal("UniqueKey is nil, want non-nil")
	}
	if *result.UniqueKey != "user:123" {
		t.Errorf("UniqueKey = %q, want %q", *result.UniqueKey, "user:123")
	}
}

func TestEnqueueOptionsComposition(t *testing.T) {
	t.Parallel()

	scheduled := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	result := pgqueue.ApplyEnqueueOptions(
		pgqueue.WithRunAt(scheduled),
		pgqueue.WithMaxRetries(10),
		pgqueue.WithUniqueKey("order:456"),
	)

	if !result.RunAt.Equal(scheduled) {
		t.Errorf("RunAt = %v, want %v", result.RunAt, scheduled)
	}
	if result.MaxRetries != 10 {
		t.Errorf("MaxRetries = %d, want 10", result.MaxRetries)
	}
	if result.UniqueKey == nil || *result.UniqueKey != "order:456" {
		t.Errorf("UniqueKey = %v, want %q", result.UniqueKey, "order:456")
	}
}

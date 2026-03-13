package pgqueue

import "time"

// JobState represents the lifecycle state of a job.
type JobState string

const (
	JobStatePending   JobState = "pending"
	JobStateRunning   JobState = "running"
	JobStateCompleted JobState = "completed"
	JobStateFailed    JobState = "failed"
	JobStateDead      JobState = "dead"
)

// Job represents a unit of work in the queue.
type Job struct {
	ID         int64
	Queue      string
	Payload    []byte
	State      JobState
	RunAt      time.Time
	Attempts   int
	MaxRetries int
	UniqueKey  *string
	LastError  *string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// enqueueParams holds optional parameters for enqueuing a job.
type enqueueParams struct {
	runAt      time.Time
	maxRetries int
	uniqueKey  *string
}

const defaultMaxRetries = 3

func defaultEnqueueParams() enqueueParams {
	return enqueueParams{
		maxRetries: defaultMaxRetries,
	}
}

// EnqueueOption configures how a job is enqueued.
type EnqueueOption func(*enqueueParams)

// WithRunAt schedules the job to run at a specific time.
// If not set, the job runs immediately.
func WithRunAt(t time.Time) EnqueueOption {
	return func(p *enqueueParams) {
		p.runAt = t
	}
}

// WithMaxRetries sets the maximum number of retry attempts.
// Defaults to 3.
func WithMaxRetries(n int) EnqueueOption {
	return func(p *enqueueParams) {
		p.maxRetries = n
	}
}

// WithUniqueKey sets a deduplication key for the job.
// Only one active job (not completed or dead) with the same queue and unique key can exist.
func WithUniqueKey(key string) EnqueueOption {
	return func(p *enqueueParams) {
		p.uniqueKey = &key
	}
}

package pgqueue

import "time"

// EnqueueParamsResult holds the result of applying enqueue options.
// Exported only for testing.
type EnqueueParamsResult struct {
	RunAt      time.Time
	MaxRetries int
	UniqueKey  *string
}

// ApplyEnqueueOptions applies options to default params and returns the result.
func ApplyEnqueueOptions(opts ...EnqueueOption) EnqueueParamsResult {
	p := defaultEnqueueParams()
	for _, opt := range opts {
		opt(&p)
	}
	return EnqueueParamsResult{
		RunAt:      p.runAt,
		MaxRetries: p.maxRetries,
		UniqueKey:  p.uniqueKey,
	}
}

// Worker internals exported for testing.
var (
	DequeueOne    = dequeueOne
	CompleteJob   = completeJob
	FailJob       = failJob
	MarkDead      = markDead
	RetryDelay    = retryDelay
	NotifyChannel = notifyChannel
	ErrNoJobs     = errNoJobs
)

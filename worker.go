package pgqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	errNoHandlers = errors.New("pgqueue: no handlers registered")
	errNoJobs     = errors.New("pgqueue: no jobs available")
)

// HandlerFunc processes a job. Return nil on success, or an error to trigger a retry.
type HandlerFunc func(ctx context.Context, job *Job) error

// WorkerOption configures Worker behavior.
type WorkerOption func(*workerConfig)

type workerConfig struct {
	pollInterval  time.Duration
	concurrency   int
	retryBaseWait time.Duration
}

const (
	defaultPollInterval  = 5 * time.Second
	defaultConcurrency   = 10
	defaultRetryBaseWait = 1 * time.Second
)

// WithPollInterval sets the fallback polling interval for checking new jobs.
// Default: 5 seconds.
func WithPollInterval(d time.Duration) WorkerOption {
	return func(c *workerConfig) {
		c.pollInterval = d
	}
}

// WithConcurrency sets the maximum number of jobs processed concurrently.
// Default: 10.
func WithConcurrency(n int) WorkerOption {
	return func(c *workerConfig) {
		c.concurrency = n
	}
}

// WithRetryBaseWait sets the base wait duration for exponential backoff.
// Actual wait = base * 2^(attempts-1).
// Default: 1 second.
func WithRetryBaseWait(d time.Duration) WorkerOption {
	return func(c *workerConfig) {
		c.retryBaseWait = d
	}
}

// Worker processes jobs from registered queues.
type Worker struct {
	pool     *pgxpool.Pool
	handlers map[string]HandlerFunc
	config   workerConfig
}

// NewWorker creates a new Worker.
func NewWorker(pool *pgxpool.Pool, opts ...WorkerOption) *Worker {
	config := workerConfig{
		pollInterval:  defaultPollInterval,
		concurrency:   defaultConcurrency,
		retryBaseWait: defaultRetryBaseWait,
	}
	for _, opt := range opts {
		opt(&config)
	}
	return &Worker{
		pool:     pool,
		handlers: make(map[string]HandlerFunc),
		config:   config,
	}
}

// Handle registers a handler for the given queue name.
func (w *Worker) Handle(queue string, handler HandlerFunc) {
	w.handlers[queue] = handler
}

// Start begins processing jobs and blocks until ctx is cancelled.
func (w *Worker) Start(ctx context.Context) error {
	if len(w.handlers) == 0 {
		return errNoHandlers
	}

	queues := make([]string, 0, len(w.handlers))
	for q := range w.handlers {
		queues = append(queues, q)
	}

	listenConn, err := w.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("pgqueue: acquire listen connection: %w", err)
	}
	defer listenConn.Release()

	for _, q := range queues {
		channel := pgx.Identifier{notifyChannel(q)}.Sanitize()
		if _, err := listenConn.Exec(ctx, "LISTEN "+channel); err != nil {
			return fmt.Errorf("pgqueue: listen %q: %w", q, err)
		}
	}

	sem := make(chan struct{}, w.config.concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		processed := false
		for _, queue := range queues {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("pgqueue: %w", err)
			}

			job, deqErr := dequeueOne(ctx, w.pool, queue)
			if deqErr != nil {
				if !errors.Is(deqErr, errNoJobs) {
					slog.ErrorContext(ctx, "pgqueue: dequeue error", "queue", queue, "error", deqErr)
				}
				continue
			}

			processed = true

			select {
			case <-ctx.Done():
				return fmt.Errorf("pgqueue: %w", ctx.Err())
			case sem <- struct{}{}:
			}

			wg.Go(func() {
				defer func() { <-sem }()
				w.processJob(ctx, job)
			})
		}

		if processed {
			continue
		}

		waitCtx, cancel := context.WithTimeout(ctx, w.config.pollInterval)
		_, _ = listenConn.Conn().WaitForNotification(waitCtx)
		cancel()

		if err := ctx.Err(); err != nil {
			return fmt.Errorf("pgqueue: %w", err)
		}
	}
}

func (w *Worker) processJob(ctx context.Context, job *Job) {
	handler := w.handlers[job.Queue]

	err := safeCall(ctx, handler, job)
	if err == nil {
		if completeErr := completeJob(ctx, w.pool, job.ID); completeErr != nil {
			slog.ErrorContext(ctx, "pgqueue: complete job error", "job_id", job.ID, "error", completeErr)
		}
		return
	}

	if job.Attempts >= job.MaxRetries {
		if deadErr := markDead(ctx, w.pool, job.ID, err); deadErr != nil {
			slog.ErrorContext(ctx, "pgqueue: mark dead error", "job_id", job.ID, "error", deadErr)
		}
		return
	}

	delay := retryDelay(w.config.retryBaseWait, job.Attempts)
	retryAt := time.Now().Add(delay)
	if failErr := failJob(ctx, w.pool, job.ID, retryAt, err); failErr != nil {
		slog.ErrorContext(ctx, "pgqueue: fail job error", "job_id", job.ID, "error", failErr)
	}
}

func safeCall(ctx context.Context, handler HandlerFunc, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("pgqueue: panic: %v", r)
		}
	}()
	return handler(ctx, job)
}

// notifyChannel returns the PostgreSQL LISTEN/NOTIFY channel name for a queue.
func notifyChannel(queue string) string {
	return "pgqueue_" + queue
}

// retryDelay calculates exponential backoff: base * 2^(attempts-1).
func retryDelay(base time.Duration, attempts int) time.Duration {
	if attempts <= 1 {
		return base
	}
	return base * time.Duration(math.Pow(2, float64(attempts-1)))
}

const dequeueOneQuery = `
UPDATE pgqueue_jobs
SET state = $1, attempts = attempts + 1, updated_at = now()
WHERE id = (
    SELECT id FROM pgqueue_jobs
    WHERE queue = $2 AND state = $3 AND run_at <= now()
    ORDER BY run_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, queue, payload, state, run_at, attempts, max_retries, unique_key, last_error, created_at, updated_at
`

func dequeueOne(ctx context.Context, db Querier, queue string) (*Job, error) {
	var job Job
	err := db.QueryRow(ctx, dequeueOneQuery, JobStateRunning, queue, JobStatePending).Scan(
		&job.ID, &job.Queue, &job.Payload, &job.State, &job.RunAt,
		&job.Attempts, &job.MaxRetries, &job.UniqueKey, &job.LastError,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errNoJobs
		}
		return nil, fmt.Errorf("pgqueue: dequeue: %w", err)
	}
	return &job, nil
}

func completeJob(ctx context.Context, db Executor, id int64) error {
	_, err := db.Exec(ctx,
		`UPDATE pgqueue_jobs SET state = $1, updated_at = now() WHERE id = $2`,
		JobStateCompleted, id,
	)
	if err != nil {
		return fmt.Errorf("pgqueue: complete: %w", err)
	}
	return nil
}

func failJob(ctx context.Context, db Executor, id int64, retryAt time.Time, lastErr error) error {
	_, err := db.Exec(ctx,
		`UPDATE pgqueue_jobs SET state = $1, run_at = $2, last_error = $3, updated_at = now() WHERE id = $4`,
		JobStatePending, retryAt, lastErr.Error(), id,
	)
	if err != nil {
		return fmt.Errorf("pgqueue: fail: %w", err)
	}
	return nil
}

func markDead(ctx context.Context, db Executor, id int64, lastErr error) error {
	_, err := db.Exec(ctx,
		`UPDATE pgqueue_jobs SET state = $1, last_error = $2, updated_at = now() WHERE id = $3`,
		JobStateDead, lastErr.Error(), id,
	)
	if err != nil {
		return fmt.Errorf("pgqueue: mark dead: %w", err)
	}
	return nil
}

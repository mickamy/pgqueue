package pgqueue

import (
	"context"
	"fmt"
	"time"
)

const enqueueQuery = `
INSERT INTO pgqueue_jobs (queue, payload, state, run_at, max_retries, unique_key)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, queue, payload, state, run_at, attempts, max_retries, unique_key, last_error, created_at, updated_at
`

// Querier is the minimal interface required to execute queries that return rows.
// Satisfied by *pgxpool.Pool, *pgx.Conn, and pgx.Tx.
type Querier interface {
	Executor
	QueryRow(ctx context.Context, sql string, args ...any) Row
}

// Row is the minimal interface for scanning a single row.
// Satisfied by pgx.Row and pgxpool.Row.
type Row interface {
	Scan(dest ...any) error
}

// Client enqueues jobs into the queue.
type Client struct {
	db Querier
}

// NewClient creates a new Client.
func NewClient(db Querier) *Client {
	return &Client{db: db}
}

// Enqueue adds a new job to the specified queue.
func (c *Client) Enqueue(ctx context.Context, queue string, payload []byte, opts ...EnqueueOption) (*Job, error) {
	return enqueue(ctx, c.db, queue, payload, opts...)
}

// EnqueueTx adds a new job within an existing transaction.
// This enables the Outbox pattern — enqueue and business logic in the same transaction.
func (c *Client) EnqueueTx(ctx context.Context, tx Querier, queue string, payload []byte, opts ...EnqueueOption) (*Job, error) {
	return enqueue(ctx, tx, queue, payload, opts...)
}

func enqueue(ctx context.Context, q Querier, queue string, payload []byte, opts ...EnqueueOption) (*Job, error) {
	p := defaultEnqueueParams()
	for _, opt := range opts {
		opt(&p)
	}

	runAt := p.runAt
	if runAt.IsZero() {
		runAt = time.Now()
	}

	var job Job
	err := q.QueryRow(ctx, enqueueQuery,
		queue,
		payload,
		JobStatePending,
		runAt,
		p.maxRetries,
		p.uniqueKey,
	).Scan(
		&job.ID,
		&job.Queue,
		&job.Payload,
		&job.State,
		&job.RunAt,
		&job.Attempts,
		&job.MaxRetries,
		&job.UniqueKey,
		&job.LastError,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("pgqueue: enqueue: %w", err)
	}

	return &job, nil
}

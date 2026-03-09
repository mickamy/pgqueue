package pgqueue

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

const schema = `
CREATE TABLE IF NOT EXISTS pgqueue_jobs (
    id          BIGSERIAL    PRIMARY KEY,
    queue       TEXT         NOT NULL,
    payload     BYTEA        NOT NULL,
    state       TEXT         NOT NULL DEFAULT 'pending',
    run_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    attempts    INTEGER      NOT NULL DEFAULT 0,
    max_retries INTEGER      NOT NULL DEFAULT 3,
    unique_key  TEXT,
    last_error  TEXT,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pgqueue_jobs_dequeue
    ON pgqueue_jobs (queue, run_at)
    WHERE state = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS idx_pgqueue_jobs_unique_key
    ON pgqueue_jobs (queue, unique_key)
    WHERE unique_key IS NOT NULL AND state NOT IN ('completed', 'dead');

CREATE OR REPLACE FUNCTION pgqueue_notify() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('pgqueue_' || NEW.queue, NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS pgqueue_jobs_notify ON pgqueue_jobs;
CREATE TRIGGER pgqueue_jobs_notify
    AFTER INSERT ON pgqueue_jobs
    FOR EACH ROW
    EXECUTE FUNCTION pgqueue_notify();
`

// Executor is the minimal interface required to execute SQL statements.
// Satisfied by *pgxpool.Pool, *pgx.Conn, and pgx.Tx.
type Executor interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// Migrate creates the pgqueue_jobs table and indexes if they do not exist.
func Migrate(ctx context.Context, exec Executor) error {
	if _, err := exec.Exec(ctx, schema); err != nil {
		return fmt.Errorf("pgqueue: migrate: %w", err)
	}
	return nil
}

package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ramanasai/cleat/internal/jobstate"
)

// Record is one stored job. Args is the plaintext JSON, or the opened envelope
// when this client can open it. A sealed row this client cannot open has nil Args.
type Record struct {
	ID          int64
	State       string
	Kind        string
	Queue       string
	Priority    int
	Attempt     int
	MaxAttempts int
	ScheduledAt time.Time
	FinalizedAt *time.Time
	CreatedAt   time.Time
	Tags        []string
	Errors      []byte
	Output      []byte
	Args        []byte
	WorkflowID  int64
	TaskName    string
}

// ListOpts filters Load's neighbors. Zero values list the newest 100 jobs.
type ListOpts struct {
	Queue string
	State string
	Kind  string
	Tags  []string
	Limit int
}

// QueueCount is how many jobs one queue holds in each state.
type QueueCount struct {
	Queue     string
	Available int
	Scheduled int
	Running   int
	Retryable int
	Completed int
	Cancelled int
	Discarded int
	Pending   int
	// Paused is true while Pause holds the queue.
	Paused bool
}

// CountOpts selects which queues to count. A nil value counts every queue.
type CountOpts struct {
	Queue string
}

const countSQL = `
WITH names AS (
	SELECT name AS queue FROM cleat_queue
	UNION
	SELECT queue FROM cleat_job
)
SELECT n.queue,
	count(*) FILTER (WHERE j.state = 'available'),
	count(*) FILTER (WHERE j.state = 'scheduled'),
	count(*) FILTER (WHERE j.state = 'running'),
	count(*) FILTER (WHERE j.state = 'retryable'),
	count(*) FILTER (WHERE j.state = 'completed'),
	count(*) FILTER (WHERE j.state = 'cancelled'),
	count(*) FILTER (WHERE j.state = 'discarded'),
	count(*) FILTER (WHERE j.state = 'pending'),
	COALESCE((SELECT q.paused_at IS NOT NULL FROM cleat_queue q WHERE q.name = n.queue), false)
FROM names n
LEFT JOIN cleat_job j ON j.queue = n.queue
WHERE ($1 = '' OR n.queue = $1)
GROUP BY n.queue
ORDER BY n.queue`

// Counts reports jobs by queue and state. A queue row with no jobs is included
// with zeros. A queue that exists only on job rows is included too. Names are
// ordered. An unknown queue name returns an empty slice.
func (c *Client) Counts(ctx context.Context, opts *CountOpts) ([]QueueCount, error) {
	if opts == nil {
		opts = &CountOpts{}
	}
	if opts.Queue != "" {
		if _, err := validQueue(opts.Queue); err != nil {
			return nil, err
		}
	}
	rows, err := c.pool.Query(ctx, countSQL, opts.Queue)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QueueCount
	for rows.Next() {
		var row QueueCount
		if err := rows.Scan(
			&row.Queue, &row.Available, &row.Scheduled, &row.Running, &row.Retryable,
			&row.Completed, &row.Cancelled, &row.Discarded, &row.Pending, &row.Paused,
		); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// Load reads one job. A missing id returns an error.
func (c *Client) Load(ctx context.Context, id int64) (*Record, error) {
	row := c.pool.QueryRow(ctx, recordSQL+` WHERE id = $1`, id)
	rec, err := c.scanRecord(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("cleat: job %d was not found", id)
	}
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// List reads jobs newest first. Limit defaults to 100 and must be 1..1000.
// Tags match jobs that share at least one tag. An empty filter matches every job.
func (c *Client) List(ctx context.Context, opts *ListOpts) ([]Record, error) {
	query, args, err := listQuery(opts)
	if err != nil {
		return nil, err
	}
	rows, err := c.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Record{}
	for rows.Next() {
		rec, err := c.scanRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

// Retry puts a discarded job back to available, clears its attempt count, and
// restores a uniqueness key when that state still holds one. The error history
// stays on the row. A workflow task cannot be retried.
func (c *Client) Retry(ctx context.Context, id int64) error {
	key, err := c.retryKey(ctx, id)
	if err != nil {
		return err
	}
	now := c.now().UTC().Truncate(time.Microsecond)
	var updated int64
	err = c.pool.QueryRow(ctx, `
		WITH updated AS (
			UPDATE cleat_job SET
				state = 'available',
				scheduled_at = $2,
				finalized_at = NULL,
				attempt = 0,
				unique_key = $3
			WHERE id = $1 AND state = 'discarded'
			RETURNING id
		)
		SELECT updated.id
		FROM updated
		LEFT JOIN LATERAL (SELECT pg_notify($4, '')) AS n ON true`,
		id, now, key, wakeChannel).Scan(&updated)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("cleat: job %d is not discarded", id)
	}
	if isUniqueViolation(err) {
		return fmt.Errorf("cleat: job %d uniqueness conflict on retry", id)
	}
	return err
}

// Wait blocks until the job is completed, cancelled, or discarded. An
// ephemeral job outside a workflow is deleted when it completes, so once Wait
// has seen such a job, its disappearance reports completed.
func (c *Client) Wait(ctx context.Context, id int64) (string, error) {
	seenEphemeral := false
	for {
		state, ephemeral, err := c.jobState(ctx, id)
		if errors.Is(err, errJobNotFound) && seenEphemeral {
			return StateCompleted, nil
		}
		if err != nil {
			return "", err
		}
		seenEphemeral = ephemeral
		if terminalState(state) {
			return state, nil
		}
		timer := time.NewTimer(c.cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
}

var errJobNotFound = errors.New("cleat: job was not found")

// jobState returns the state and whether the row is deleted on completion:
// ephemeral and not part of a workflow.
func (c *Client) jobState(ctx context.Context, id int64) (string, bool, error) {
	var state string
	var ephemeral bool
	err := c.pool.QueryRow(ctx, `
		SELECT state::text, ephemeral AND workflow_id IS NULL FROM cleat_job WHERE id = $1`, id).Scan(&state, &ephemeral)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, fmt.Errorf("%w: %d", errJobNotFound, id)
	}
	return state, ephemeral, err
}

func terminalState(state string) bool {
	switch state {
	case StateCompleted, StateCancelled, StateDiscarded:
		return true
	default:
		return false
	}
}

func (c *Client) retryKey(ctx context.Context, id int64) ([]byte, error) {
	var state string
	var fingerprint []byte
	var maskText *string
	var workflowID *int64
	err := c.pool.QueryRow(ctx, `
		SELECT state::text, unique_fingerprint, unique_states::text, workflow_id
		FROM cleat_job WHERE id = $1`, id).Scan(&state, &fingerprint, &maskText, &workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("cleat: job %d was not found", id)
	}
	if err != nil {
		return nil, err
	}
	if workflowID != nil {
		// Its dependents were already cancelled or released, and its workflow may be
		// finalized, so running it again would not restore the workflow.
		return nil, fmt.Errorf("cleat: job %d is a workflow task; insert a new workflow instead of retrying it", id)
	}
	if state != StateDiscarded {
		return nil, fmt.Errorf("cleat: job %d is not discarded", id)
	}
	return heldKey(fingerprint, maskText, StateAvailable)
}

func heldKey(fingerprint []byte, maskText *string, state string) ([]byte, error) {
	if fingerprint == nil || maskText == nil {
		return nil, nil
	}
	mask, err := jobstate.Parse(*maskText)
	if err != nil {
		return nil, err
	}
	if !jobstate.Holds(mask, state) {
		return nil, nil
	}
	return fingerprint, nil
}

const recordSQL = `
	SELECT id, state::text, kind, queue, priority, attempt, max_attempts, scheduled_at, finalized_at, created_at,
		tags, errors, job_output, args, workflow_id, task_name,
		args_ciphertext, args_nonce, args_digest, kem_param, kem_key_id, kem_ciphertext,
		sig_param, sig_key_id, signature, unique_fingerprint
	FROM cleat_job`

type recordScan interface {
	Scan(dest ...any) error
}

func (c *Client) scanRecord(row recordScan) (*Record, error) {
	var rec Record
	var tags []string
	var workflowID *int64
	var taskName *string
	sealed := storedJob{}
	err := row.Scan(
		&rec.ID, &rec.State, &rec.Kind, &rec.Queue, &rec.Priority, &rec.Attempt, &rec.MaxAttempts,
		&rec.ScheduledAt, &rec.FinalizedAt, &rec.CreatedAt,
		&tags, &rec.Errors, &rec.Output, &rec.Args, &workflowID, &taskName,
		&sealed.ciphertext, &sealed.nonce, &sealed.digest, &sealed.kemParam, &sealed.kemKeyID, &sealed.kemCiphertext,
		&sealed.sigParam, &sealed.sigKeyID, &sealed.signature, &sealed.fingerprint,
	)
	if err != nil {
		return nil, err
	}
	if tags == nil {
		tags = []string{}
	}
	rec.Tags = tags
	// A job with no errors stores an empty JSON array. Report that as nil, so
	// len(rec.Errors) == 0 means there is nothing to show.
	if string(bytes.TrimSpace(rec.Errors)) == "[]" {
		rec.Errors = nil
	}
	if workflowID != nil {
		rec.WorkflowID = *workflowID
	}
	if taskName != nil {
		rec.TaskName = *taskName
	}
	c.openRecord(&rec, sealed)
	return &rec, nil
}

func (c *Client) openRecord(rec *Record, sealed storedJob) {
	if len(rec.Args) > 0 || c.cfg.Profile != ProfileProduction {
		return
	}
	sealed.Job = rec.job()
	plain, err := c.materialize(sealed)
	if err != nil {
		rec.Args = nil
		return
	}
	rec.Args = plain
}

func (rec Record) job() Job {
	return Job{
		ID: rec.ID, Kind: rec.Kind, Queue: rec.Queue, Priority: rec.Priority,
		Attempt: rec.Attempt, MaxAttempts: rec.MaxAttempts, ScheduledAt: rec.ScheduledAt,
		Tags: rec.Tags, WorkflowID: rec.WorkflowID, TaskName: rec.TaskName,
	}
}

func listQuery(opts *ListOpts) (string, []any, error) {
	if opts == nil {
		opts = &ListOpts{}
	}
	limit := opts.Limit
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > 1000 {
		return "", nil, errors.New("cleat: list limit must be 1..1000")
	}
	if err := listFilter(opts); err != nil {
		return "", nil, err
	}
	tags := opts.Tags
	if len(tags) == 0 {
		tags = []string{}
	}
	query := recordSQL + `
		WHERE ($1 = '' OR queue = $1)
		  AND ($2 = '' OR state::text = $2)
		  AND ($3 = '' OR kind = $3)
		  AND (cardinality($4::text[]) = 0 OR tags && $4::text[])
		ORDER BY id DESC
		LIMIT $5`
	return query, []any{opts.Queue, opts.State, opts.Kind, tags, limit}, nil
}

func listFilter(opts *ListOpts) error {
	if opts.Queue != "" {
		if _, err := validQueue(opts.Queue); err != nil {
			return err
		}
	}
	if opts.Kind != "" {
		if err := validKind(opts.Kind); err != nil {
			return err
		}
	}
	if opts.State != "" && !knownState(opts.State) {
		return fmt.Errorf("cleat: unknown state %q", opts.State)
	}
	_, err := validTags(opts.Tags)
	return err
}

func knownState(state string) bool {
	switch state {
	case StateAvailable, StateScheduled, StateRunning, StateRetryable,
		StateCompleted, StateCancelled, StateDiscarded, StatePending:
		return true
	default:
		return false
	}
}

package core

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ramanasai/cleat/internal/jobstate"
)

func (c *Client) maintainLoop(ep *epoch) {
	defer ep.producerWG.Done()
	ticker := time.NewTicker(c.cfg.PollInterval)
	defer ticker.Stop()
	for {
		_ = c.maintain(ep.runCtx)
		select {
		case <-ep.runCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Client) maintain(ctx context.Context) error {
	if c.shouldElect() {
		ok, err := c.elect(ctx)
		if err != nil || !ok {
			return err
		}
	} else if !c.isLeader() {
		return nil
	}
	if c.heavyDue() {
		if err := c.rescue(ctx); err != nil {
			return err
		}
		if err := c.retain(ctx); err != nil {
			return err
		}
		if err := c.releaseWaitingSequences(ctx); err != nil {
			return err
		}
		c.mu.Lock()
		c.lastHeavy = time.Now()
		c.mu.Unlock()
	}
	if err := c.expireDeadlines(ctx); err != nil {
		return err
	}
	return c.evaluatePeriodic(ctx)
}

func (c *Client) shouldElect() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leader {
		if !c.lastElect.IsZero() && time.Since(c.lastElect) < time.Second {
			return false
		}
		c.lastElect = time.Now()
		return true
	}
	gap := c.cfg.LeaseFor / 3
	if gap <= 0 {
		gap = time.Second
	}
	if time.Since(c.lastElect) < gap {
		return false
	}
	c.lastElect = time.Now()
	return true
}

func (c *Client) heavyDue() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastHeavy.IsZero() || time.Since(c.lastHeavy) >= time.Second
}

// elect takes or renews the lease. Times come from the database clock unless
// Config.Now is set, so a client whose own clock runs ahead cannot take a
// lease that has not expired. The local lease deadline is measured on this
// process's monotonic clock from before the request, so it never outlives
// the lease the database recorded.
func (c *Client) elect(ctx context.Context) (bool, error) {
	started := time.Now()
	var now *time.Time
	if !c.cfg.dbClock {
		t := c.now()
		now = &t
	}
	var id string
	err := c.pool.QueryRow(ctx, `
		WITH clock AS (
			SELECT COALESCE($3::timestamptz, date_trunc('microseconds', clock_timestamp())) AS now
		)
		INSERT INTO cleat_leader (name, leader_id, elected_at, expires_at)
		SELECT $1, $2, clock.now, clock.now + $4::bigint * interval '1 microsecond' FROM clock
		ON CONFLICT (name) DO UPDATE SET
			leader_id = EXCLUDED.leader_id,
			elected_at = EXCLUDED.elected_at,
			expires_at = EXCLUDED.expires_at
		WHERE cleat_leader.expires_at < EXCLUDED.elected_at OR cleat_leader.leader_id = $2
		RETURNING leader_id`,
		c.cfg.LeaseName, c.id, now, c.cfg.LeaseFor.Microseconds(),
	).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			c.setLeader(false)
			return false, nil
		}
		c.setLeader(false)
		return false, err
	}
	if id != c.id {
		c.setLeader(false)
		return false, nil
	}
	c.setLeader(true)
	c.mu.Lock()
	c.leaseUntil = started.Add(c.cfg.LeaseFor)
	c.mu.Unlock()
	return true, nil
}

func (c *Client) releaseLease(ctx context.Context) error {
	_, err := c.pool.Exec(ctx, `
		DELETE FROM cleat_leader
		WHERE name = $1 AND leader_id = $2`, c.cfg.LeaseName, c.id)
	if err != nil {
		return err
	}
	c.setLeader(false)
	return nil
}

func (c *Client) setLeader(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader && !v {
		for i := range c.lastPeriodic {
			c.lastPeriodic[i] = time.Time{}
			c.ranStart[i] = false
		}
	}
	c.leader = v
}

type stuckJob struct {
	id          int64
	attempt     int
	maxAttempts int
	fingerprint []byte
	maskText    *string
	workflowID  *int64
}

func (c *Client) rescue(ctx context.Context) error {
	if !c.isLeader() {
		return nil
	}
	now := c.now()
	jobs, err := c.stuckJobs(ctx, now)
	if err != nil {
		return err
	}
	return c.rescueJobs(ctx, jobs, now)
}

// stuckJobs finds running jobs older than their queue's rescue threshold, or
// this client's Config.RescueAfter when the queue sets none.
func (c *Client) stuckJobs(ctx context.Context, now time.Time) ([]stuckJob, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT j.id, j.attempt, j.max_attempts, j.unique_fingerprint, j.unique_states::text, j.workflow_id
		FROM cleat_job AS j
		LEFT JOIN cleat_queue AS q ON q.name = j.queue
		WHERE j.state = 'running'
		  AND j.attempted_at < $1::timestamptz - COALESCE(q.rescue_after_ns, $2) / 1000 * interval '1 microsecond'`,
		now, c.cfg.RescueAfter.Nanoseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []stuckJob
	for rows.Next() {
		var job stuckJob
		if err := rows.Scan(&job.id, &job.attempt, &job.maxAttempts, &job.fingerprint, &job.maskText, &job.workflowID); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

// rescueJobs rescues each stuck job in its own transaction. One failure does
// not stop the rest. The first error is returned after every job was tried.
func (c *Client) rescueJobs(ctx context.Context, jobs []stuckJob, now time.Time) error {
	var first error
	rescued := false
	for _, job := range jobs {
		ok, err := c.rescueOne(ctx, job, now)
		if err != nil && first == nil {
			first = err
		}
		rescued = rescued || ok
	}
	if rescued {
		c.poke()
	}
	return first
}

// rescueOne moves one stuck job and, when it is discarded, writes its
// dead-letter copy and reconciles its workflow in the same transaction.
func (c *Client) rescueOne(ctx context.Context, job stuckJob, now time.Time) (bool, error) {
	state, key, finalized, err := rescueTarget(job, now)
	if err != nil {
		return false, err
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if job.workflowID != nil && state == StateDiscarded {
		if err := lockWorkflow(ctx, tx, *job.workflowID); err != nil {
			return false, err
		}
	}
	tag, err := tx.Exec(ctx, `
		UPDATE cleat_job SET
			state = $2::cleat_job_state,
			scheduled_at = $3::timestamptz,
			finalized_at = $4,
			unique_key = $5,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $3::timestamptz, 'error', 'abandoned'::text))
		WHERE id = $1 AND state = 'running' AND attempt = $6`,
		job.id, state, now, finalized, key, job.attempt)
	if err != nil {
		return false, err
	}
	// The job finished or was claimed again after the stuck scan, so leave it.
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	if state == StateDiscarded {
		if err := c.deadLetterTx(ctx, tx, job.id); err != nil {
			return false, err
		}
		if err := c.releaseSequence(ctx, tx, job.id); err != nil {
			return false, err
		}
		if job.workflowID != nil {
			if err := c.reconcileWorkflow(ctx, tx, *job.workflowID); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func rescueTarget(job stuckJob, now time.Time) (string, []byte, *time.Time, error) {
	mask, err := uniqueMask(job.maskText)
	if err != nil {
		return "", nil, nil, err
	}
	if job.attempt >= job.maxAttempts {
		return StateDiscarded, nil, &now, nil
	}
	var key []byte
	if job.fingerprint != nil && jobstate.Holds(mask, StateRetryable) {
		key = job.fingerprint
	}
	return StateRetryable, key, nil, nil
}

func uniqueMask(text *string) (uint8, error) {
	if text == nil {
		return jobstate.DefaultMask, nil
	}
	return jobstate.Parse(*text)
}

func (c *Client) retain(ctx context.Context) error {
	if !c.isLeader() {
		return nil
	}
	now := c.now()
	for _, state := range []string{StateCompleted, StateCancelled, StateDiscarded} {
		if err := c.retainState(ctx, state, now); err != nil {
			return err
		}
	}
	return c.retainWorkflows(ctx, now.Add(-c.cfg.CompletedRetention))
}

// retainWorkflows deletes finalized workflows that have no task rows left and
// finalized before cutoff, together with their signals.
func (c *Client) retainWorkflows(ctx context.Context, cutoff time.Time) error {
	for {
		var deleted int
		err := c.pool.QueryRow(ctx, `
			WITH gone AS (
				DELETE FROM cleat_workflow
				WHERE id IN (
					SELECT w.id FROM cleat_workflow AS w
					WHERE w.finalized_at < $1
					  AND NOT EXISTS (SELECT 1 FROM cleat_job AS j WHERE j.workflow_id = w.id)
					LIMIT $2
				)
				RETURNING id
			),
			signals AS (
				DELETE FROM cleat_signal AS s USING gone WHERE s.workflow_id = gone.id
				RETURNING 1
			)
			SELECT count(*) FROM gone`,
			cutoff, retainBatch).Scan(&deleted)
		if err != nil {
			return err
		}
		if deleted < retainBatch {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

func (c *Client) retainState(ctx context.Context, state string, now time.Time) error {
	queues, err := c.queuesInState(ctx, state)
	if err != nil {
		return err
	}
	for _, name := range queues {
		keep := c.retentionFor(name, state)
		if err := c.retainQueue(ctx, state, name, now.Add(-keep)); err != nil {
			return err
		}
	}
	return nil
}

// retainBatch bounds each delete so one pass never holds locks for long.
const retainBatch = 5000

// retainQueue deletes expired terminal rows in batches. A task of a workflow
// that is still open is kept: its pending siblings read its state and output.
func (c *Client) retainQueue(ctx context.Context, state, queue string, cutoff time.Time) error {
	for {
		tag, err := c.pool.Exec(ctx, `
			DELETE FROM cleat_job
			WHERE id IN (
				SELECT j.id FROM cleat_job AS j
				WHERE j.state = $1::cleat_job_state AND j.queue = $2 AND j.finalized_at < $3
				  AND (j.workflow_id IS NULL OR NOT EXISTS (
				      SELECT 1 FROM cleat_workflow AS w
				      WHERE w.id = j.workflow_id AND w.finalized_at IS NULL
				  ))
				LIMIT $4
			)`,
			state, queue, cutoff, retainBatch)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < retainBatch {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

func (c *Client) queuesInState(ctx context.Context, state string) ([]string, error) {
	rows, err := c.pool.Query(ctx, `SELECT DISTINCT queue FROM cleat_job WHERE state = $1::cleat_job_state`, state)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var queues []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		queues = append(queues, name)
	}
	return queues, rows.Err()
}

func (c *Client) retentionFor(queue, state string) time.Duration {
	q := c.cfg.Queues[queue]
	switch state {
	case StateCompleted:
		if q.CompletedRetention > 0 {
			return q.CompletedRetention
		}
		return c.cfg.CompletedRetention
	case StateCancelled:
		if q.CancelledRetention > 0 {
			return q.CancelledRetention
		}
		return c.cfg.CancelledRetention
	default:
		if q.DiscardedRetention > 0 {
			return q.DiscardedRetention
		}
		return c.cfg.DiscardedRetention
	}
}

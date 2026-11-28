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

func (c *Client) elect(ctx context.Context) (bool, error) {
	now := c.now()
	exp := now.Add(c.cfg.LeaseFor)
	var id string
	err := c.pool.QueryRow(ctx, `
		INSERT INTO cleat_leader (name, leader_id, elected_at, expires_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE SET
			leader_id = EXCLUDED.leader_id,
			elected_at = EXCLUDED.elected_at,
			expires_at = EXCLUDED.expires_at
		WHERE cleat_leader.expires_at < $3 OR cleat_leader.leader_id = $2
		RETURNING leader_id`,
		c.cfg.LeaseName, c.id, now, exp,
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
	jobs, err := c.stuckJobs(ctx, now.Add(-c.cfg.RescueAfter))
	if err != nil {
		return err
	}
	flows, err := c.rescueJobs(ctx, jobs, now)
	if err != nil {
		return err
	}
	return c.wakeFlows(ctx, flows)
}

func (c *Client) stuckJobs(ctx context.Context, cutoff time.Time) ([]stuckJob, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT id, attempt, max_attempts, unique_fingerprint, unique_states::text, workflow_id
		FROM cleat_job
		WHERE state = 'running' AND attempted_at < $1`, cutoff)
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

func (c *Client) rescueJobs(ctx context.Context, jobs []stuckJob, now time.Time) ([]int64, error) {
	var flows []int64
	for _, job := range jobs {
		flow, err := c.rescueOne(ctx, job, now)
		if err != nil {
			return nil, err
		}
		if flow != nil {
			flows = append(flows, *flow)
		}
	}
	return flows, nil
}

func (c *Client) rescueOne(ctx context.Context, job stuckJob, now time.Time) (*int64, error) {
	state, key, finalized, err := rescueTarget(job, now)
	if err != nil {
		return nil, err
	}
	if _, err := c.pool.Exec(ctx, `
		UPDATE cleat_job SET
			state = $2::cleat_job_state,
			scheduled_at = $3::timestamptz,
			finalized_at = $4,
			unique_key = $5,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $3::timestamptz, 'error', 'abandoned'))
		WHERE id = $1 AND state = 'running'`,
		job.id, state, now, finalized, key); err != nil {
		return nil, err
	}
	if state != StateDiscarded {
		return nil, nil
	}
	if err := c.ensureDeadLetter(ctx, job.id); err != nil {
		return nil, err
	}
	return job.workflowID, nil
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

func (c *Client) wakeFlows(ctx context.Context, flows []int64) error {
	for _, id := range flows {
		if err := c.reconcileAndWake(ctx, id); err != nil {
			return err
		}
	}
	return nil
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
	return nil
}

func (c *Client) retainState(ctx context.Context, state string, now time.Time) error {
	queues, err := c.queuesInState(ctx, state)
	if err != nil {
		return err
	}
	for _, name := range queues {
		keep := c.retentionFor(name, state)
		if _, err := c.pool.Exec(ctx, `
			DELETE FROM cleat_job
			WHERE state = $1::cleat_job_state AND queue = $2 AND finalized_at < $3`,
			state, name, now.Add(-keep)); err != nil {
			return err
		}
	}
	return nil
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

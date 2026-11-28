package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// db is the caller's pool or a transaction. One statement on the pool commits by itself.
type db interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type snoozeErr struct {
	d time.Duration
}

func (e snoozeErr) Error() string { return "cleat: snooze" }

// Snooze asks the client to run the same job later without consuming an attempt.
func Snooze(d time.Duration) error {
	if d <= 0 {
		return errors.New("cleat: snooze duration must be positive")
	}
	return snoozeErr{d: d}
}

func (c *Client) produce(ep *epoch, queue string) {
	defer ep.producerWG.Done()
	kick := make(chan struct{}, 1)
	c.addKick(kick)
	defer c.removeKick(kick)
	ticker := time.NewTicker(c.cfg.PollInterval)
	defer ticker.Stop()
	var nextBeat time.Time
	beat := func() {
		now := time.Now()
		if !nextBeat.IsZero() && now.Before(nextBeat) {
			return
		}
		if c.heartbeat(ep.runCtx, queue) == nil {
			nextBeat = now.Add(time.Second)
		}
	}
	beat()
	for {
		if ep.runCtx.Err() != nil {
			return
		}
		c.fetchAndRun(ep, queue)
		select {
		case <-ep.runCtx.Done():
			return
		case <-ticker.C:
			beat()
		case <-kick:
		}
	}
}

func (c *Client) heartbeat(ctx context.Context, queue string) error {
	now := c.now()
	_, err := c.pool.Exec(ctx, `
		INSERT INTO cleat_queue (name, created_at, updated_at)
		VALUES ($1, $2, $2)
		ON CONFLICT (name) DO UPDATE SET updated_at = EXCLUDED.updated_at`,
		queue, now)
	return err
}

// Pause stops workers from fetching the named queue. The name "*" pauses every queue.
func (c *Client) Pause(ctx context.Context, name string) error {
	now := c.now()
	if name == "*" {
		for queue := range c.cfg.Queues {
			if err := c.Pause(ctx, queue); err != nil {
				return err
			}
		}
		_, err := c.pool.Exec(ctx, `UPDATE cleat_queue SET paused_at = $1, updated_at = $1 WHERE paused_at IS NULL`, now)
		return err
	}
	if name == "" || len(name) >= 128 {
		return fmt.Errorf("cleat: invalid queue %q", name)
	}
	_, err := c.pool.Exec(ctx, `
		INSERT INTO cleat_queue (name, created_at, updated_at, paused_at)
		VALUES ($1, $2, $2, $2)
		ON CONFLICT (name) DO UPDATE SET paused_at = $2, updated_at = $2`,
		name, now)
	return err
}

// Resume lets workers fetch the named queue again. The name "*" resumes every queue.
func (c *Client) Resume(ctx context.Context, name string) error {
	now := c.now()
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if name == "*" {
		if _, err := tx.Exec(ctx, `UPDATE cleat_queue SET paused_at = NULL, updated_at = $1`, now); err != nil {
			return err
		}
	} else if _, err := tx.Exec(ctx, `
		INSERT INTO cleat_queue (name, created_at, updated_at, paused_at)
		VALUES ($1, $2, $2, NULL)
		ON CONFLICT (name) DO UPDATE SET paused_at = NULL, updated_at = $2`,
		name, now); err != nil {
		return err
	}
	if err := c.notifyWake(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}

// Cancel moves a non-terminal job to cancelled.
func (c *Client) Cancel(ctx context.Context, id int64) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	now := c.now()
	var workflowID *int64
	// Take the workflow lock before the task row, in the same order as completion.
	err = tx.QueryRow(ctx, `SELECT workflow_id FROM cleat_job WHERE id = $1`, id).Scan(&workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("cleat: job %d is not cancellable", id)
	}
	if err != nil {
		return err
	}
	if workflowID != nil {
		if err := lockWorkflow(ctx, tx, *workflowID); err != nil {
			return err
		}
	}
	err = tx.QueryRow(ctx, `
		UPDATE cleat_job
		SET state = 'cancelled', finalized_at = $2, unique_key = NULL
		WHERE id = $1 AND state NOT IN ('cancelled', 'completed', 'discarded')
		RETURNING workflow_id`,
		id, now).Scan(&workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("cleat: job %d is not cancellable", id)
	}
	if err != nil {
		return err
	}
	if workflowID != nil {
		if err := c.reconcileWorkflow(ctx, tx, *workflowID); err != nil {
			return err
		}
	}
	if err := c.releaseSequence(ctx, tx, id); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}

// claimTimeout bounds one claim, which no longer stops when the client does.
const claimTimeout = 10 * time.Second

func (c *Client) fetchAndRun(ep *epoch, queue string) {
	sem := c.sem[queue]
	reserved := 0
reserve:
	for reserved < cap(sem) {
		select {
		case sem <- struct{}{}:
			reserved++
		default:
			break reserve
		}
	}
	if reserved == 0 {
		return
	}
	// Stop cancels runCtx. A claim interrupted after Postgres committed it would
	// report an error while its rows stay running with no worker, and rescue
	// would later count them as abandoned. So a claim that has started runs to
	// the end, bounded by its own timeout, and its jobs run as usual.
	claimCtx, cancelClaim := context.WithTimeout(context.WithoutCancel(ep.runCtx), claimTimeout)
	jobs, err := c.lockJobs(claimCtx, queue, reserved)
	cancelClaim()
	if err != nil {
		for i := 0; i < reserved; i++ {
			<-sem
		}
		return
	}
	extra := reserved - len(jobs)
	for i := 0; i < extra; i++ {
		<-sem
	}
	if len(jobs) == 0 {
		return
	}
	// A fetch that filled every free slot suggests more work is waiting, so each
	// finished job asks the producer to fetch again instead of waiting for the
	// next poll tick.
	more := len(jobs) == reserved
	for _, job := range jobs {
		ep.workerWG.Add(1)
		go func() {
			defer ep.workerWG.Done()
			defer func() {
				c.inflightAdd(job.slot, -1)
				<-sem
				if more {
					c.poke()
				}
			}()
			c.runJob(ep, job)
		}()
	}
}

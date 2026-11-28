package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ramanasai/cleat/internal/jobstate"
)

func (c *Client) runJob(ep *epoch, job storedJob) {
	defer func() {
		if rec := recover(); rec != nil {
			cause := fmt.Errorf("panic: %v", rec)
			settle(func(ctx context.Context) error { return c.failJob(ctx, job, cause) })
		}
	}()
	plain, err := c.materialize(job)
	if err != nil {
		cause := err
		settle(func(ctx context.Context) error { return c.failJob(ctx, job, cause) })
		return
	}
	job.Args = plain
	if err := c.loadInputs(ep.workCtx, &job); err != nil {
		cause := err
		settle(func(ctx context.Context) error { return c.failJob(ctx, job, cause) })
		return
	}
	handler := c.workers[job.Kind]
	workCtx := context.WithValue(ep.workCtx, ckptKey{}, func(ctx context.Context, data []byte) error {
		_, err := c.pool.Exec(ctx, `UPDATE cleat_job SET checkpoint = $2 WHERE id = $1 AND state = 'running'`, job.ID, data)
		return err
	})
	err = handler.work(workCtx, &job.Job)
	switch {
	case err == nil:
		settle(func(ctx context.Context) error { return c.completeJob(ctx, job, handler.complete) })
	case errors.As(err, &snoozeErr{}):
		var snoozed snoozeErr
		errors.As(err, &snoozed)
		settle(func(ctx context.Context) error { return c.snoozeJob(ctx, job, snoozed.d) })
	case errors.Is(err, context.Canceled) && ep.workCtx.Err() != nil:
		settle(func(ctx context.Context) error { return c.requeueJob(ctx, job) })
	default:
		cause := err
		settle(func(ctx context.Context) error { return c.failJob(ctx, job, cause) })
	}
}

// settle retries a terminal state write. A row left running is rescued later.
func settle(fn func(context.Context) error) {
	waits := []time.Duration{0, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond}
	for _, wait := range waits {
		if wait > 0 {
			time.Sleep(wait)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := fn(ctx)
		cancel()
		if err == nil {
			return
		}
	}
}

func (c *Client) materialize(job storedJob) ([]byte, error) {
	if c.cfg.Profile == ProfileDev {
		return job.args, nil
	}
	if job.sigKeyID == nil || job.sigParam == nil || *job.sigParam != ParamMLDSA65 {
		return nil, failedVerify(nil)
	}
	signer := c.signerByID(*job.sigKeyID)
	if signer == nil {
		return nil, failedVerify(nil)
	}
	payload := signingPayload(signFields{
		id: job.ID, kind: job.Kind, queue: job.Queue,
		priority: job.Priority, maxAttempts: job.MaxAttempts,
		scheduled: job.ScheduledAt.UTC().Truncate(time.Microsecond),
		digest:    job.digest, ciphertext: job.ciphertext,
	})
	if err := signer.verify(payload, job.signature); err != nil {
		return nil, failedVerify(err)
	}
	if job.kemKeyID == nil || job.kemParam == nil {
		return nil, failedVerify(nil)
	}
	key := c.kem[*job.kemKeyID]
	if key == nil {
		return nil, failedVerify(nil)
	}
	plain, err := openArgs(key, envelope{
		param:      *job.kemParam,
		keyID:      *job.kemKeyID,
		kem:        job.kemCiphertext,
		nonce:      job.nonce,
		ciphertext: job.ciphertext,
	})
	if err != nil {
		return nil, failedVerify(err)
	}
	return plain, nil
}

func (c *Client) completeJob(ctx context.Context, job storedJob, complete func(context.Context, pgx.Tx, *Job) error) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.writeCompletion(ctx, tx, job); err != nil {
		return err
	}
	if err := c.finishCompletion(ctx, tx, job, complete); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.noteComplete(ctx, job.Job)
	if job.WorkflowID != 0 {
		c.poke()
	}
	return nil
}

func (c *Client) writeCompletion(ctx context.Context, tx pgx.Tx, job storedJob) error {
	output, err := jobOutput(job.Output)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE cleat_job
		SET state = 'completed', finalized_at = $2, unique_key = $3, job_output = COALESCE($4::jsonb, job_output)
		WHERE id = $1 AND state = 'running'`,
		job.ID, c.now(), completedKey(job), output)
	if err != nil {
		return err
	}
	return completionTag(ctx, tx, job.ID, tag.RowsAffected())
}

func completedKey(job storedJob) []byte {
	if job.fingerprint != nil && jobstate.Holds(job.uniqueStates, StateCompleted) {
		return job.fingerprint
	}
	return nil
}

func jobOutput(raw []byte) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("cleat: job output is not valid JSON")
	}
	return string(raw), nil
}

func completionTag(ctx context.Context, tx pgx.Tx, id int64, rows int64) error {
	if rows == 1 {
		return nil
	}
	var state string
	if err := tx.QueryRow(ctx, `SELECT state FROM cleat_job WHERE id = $1`, id).Scan(&state); err != nil {
		return err
	}
	if state != StateRunning {
		return nil
	}
	return fmt.Errorf("cleat: job %d was not running", id)
}

func (c *Client) finishCompletion(ctx context.Context, tx pgx.Tx, job storedJob, complete func(context.Context, pgx.Tx, *Job) error) error {
	if err := c.runComplete(ctx, tx, job, complete); err != nil {
		return err
	}
	return c.afterComplete(ctx, tx, job)
}

func (c *Client) runComplete(ctx context.Context, tx pgx.Tx, job storedJob, complete func(context.Context, pgx.Tx, *Job) error) error {
	if complete == nil {
		return nil
	}
	if err := complete(ctx, tx, &job.Job); err != nil {
		_ = tx.Rollback(ctx)
		return c.failJob(ctx, job, err)
	}
	return nil
}

func (c *Client) afterComplete(ctx context.Context, tx pgx.Tx, job storedJob) error {
	if job.WorkflowID != 0 {
		return c.reconcileWorkflow(ctx, tx, job.WorkflowID)
	}
	if !job.ephemeral {
		return nil
	}
	_, err := tx.Exec(ctx, `DELETE FROM cleat_job WHERE id = $1`, job.ID)
	return err
}

func (c *Client) loadInputs(ctx context.Context, job *storedJob) error {
	if job.WorkflowID == 0 || len(job.dependsOn) == 0 {
		return nil
	}
	rows, err := c.pool.Query(ctx, `
		SELECT task_name, job_output
		FROM cleat_job
		WHERE workflow_id = $1 AND task_name = ANY($2)`, job.WorkflowID, job.dependsOn)
	if err != nil {
		return err
	}
	defer rows.Close()
	job.Inputs = map[string][]byte{}
	for rows.Next() {
		var name string
		var output []byte
		if err := rows.Scan(&name, &output); err != nil {
			return err
		}
		job.Inputs[name] = output
	}
	return rows.Err()
}

func (c *Client) snoozeJob(ctx context.Context, job storedJob, d time.Duration) error {
	when := c.now().Add(d).UTC().Truncate(time.Microsecond)
	var key []byte
	if job.fingerprint != nil && jobstate.Holds(job.uniqueStates, StateScheduled) {
		key = job.fingerprint
	}
	_, err := c.pool.Exec(ctx, `
		UPDATE cleat_job SET
			state = 'scheduled',
			scheduled_at = $2,
			attempt = GREATEST(attempt - 1, 0),
			unique_key = $3
		WHERE id = $1 AND state = 'running'`,
		job.ID, when, key)
	return err
}

func (c *Client) requeueJob(ctx context.Context, job storedJob) error {
	now := c.now()
	var key []byte
	if job.fingerprint != nil && jobstate.Holds(job.uniqueStates, StateAvailable) {
		key = job.fingerprint
	}
	_, err := c.pool.Exec(ctx, `
		UPDATE cleat_job SET
			state = 'available',
			scheduled_at = $2,
			attempt = GREATEST(attempt - 1, 0),
			unique_key = $3
		WHERE id = $1 AND state = 'running'`,
		job.ID, now, key)
	return err
}

func (c *Client) failJob(ctx context.Context, job storedJob, cause error) error {
	now := c.now()
	discard := job.Attempt >= job.MaxAttempts
	state := StateRetryable
	var finalized *time.Time
	scheduled := now.Add(c.retryWait(job.Attempt, cause))
	var key []byte
	if discard {
		state = StateDiscarded
		finalized = &now
	} else if job.fingerprint != nil && jobstate.Holds(job.uniqueStates, StateRetryable) {
		key = job.fingerprint
	}
	_, err := c.pool.Exec(ctx, `
		UPDATE cleat_job SET
			state = $2::cleat_job_state,
			scheduled_at = $3,
			finalized_at = $4,
			unique_key = $5,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $6::timestamptz, 'error', $7::text))
		WHERE id = $1 AND state = 'running'`,
		job.ID, state, scheduled, finalized, key, now, cause.Error())
	if err != nil {
		return err
	}
	c.noteError(ctx, job.Job, cause)
	if state == StateDiscarded && !errors.Is(cause, errVerify) {
		if err := c.ensureDeadLetter(ctx, job.ID); err != nil {
			return err
		}
	}
	if job.WorkflowID != 0 && state == StateDiscarded {
		return c.reconcileAndWake(ctx, job.WorkflowID)
	}
	return nil
}

func (c *Client) backoff(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	base := math.Pow(float64(failures), 4)
	frac := 0.0
	var b [1]byte
	if _, err := ioRead(c.cfg.Rand, b[:]); err == nil {
		frac = (float64(b[0])/255)*2 - 1
	}
	return time.Duration(base * (1 + 0.1*frac) * float64(time.Second))
}

func ioRead(r interface{ Read([]byte) (int, error) }, p []byte) (int, error) {
	if r == nil {
		return 0, errors.New("nil rand")
	}
	return r.Read(p)
}

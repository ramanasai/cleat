package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// TaskStatus is one task inside WorkflowStatus.
type TaskStatus struct {
	ID      int64
	Name    string
	Kind    string
	State   string
	Attempt int
}

// WorkflowStatus is a workflow and the state of each task.
// Open is false once every task is terminal.
type WorkflowStatus struct {
	ID          int64
	Open        bool
	CreatedAt   time.Time
	FinalizedAt *time.Time
	Tasks       []TaskStatus
}

// WorkflowStatus reads a workflow and its tasks, ordered by insertion.
func (c *Client) WorkflowStatus(ctx context.Context, id int64) (*WorkflowStatus, error) {
	if id == 0 {
		return nil, errors.New("cleat: workflow id is required")
	}
	var status WorkflowStatus
	err := c.pool.QueryRow(ctx, `
		SELECT id, created_at, finalized_at FROM cleat_workflow WHERE id = $1`, id).Scan(
		&status.ID, &status.CreatedAt, &status.FinalizedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("cleat: workflow %d not found", id)
	}
	if err != nil {
		return nil, err
	}
	status.Open = status.FinalizedAt == nil
	rows, err := c.pool.Query(ctx, `
		SELECT id, task_name, kind, state, attempt
		FROM cleat_job WHERE workflow_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var task TaskStatus
		if err := rows.Scan(&task.ID, &task.Name, &task.Kind, &task.State, &task.Attempt); err != nil {
			return nil, err
		}
		status.Tasks = append(status.Tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &status, nil
}

// CancelWorkflow cancels every task that is not already terminal and finalizes the workflow.
func (c *Client) CancelWorkflow(ctx context.Context, id int64) error {
	if id == 0 {
		return errors.New("cleat: workflow id is required")
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var finalized *time.Time
	err = tx.QueryRow(ctx, `SELECT finalized_at FROM cleat_workflow WHERE id = $1 FOR UPDATE`, id).Scan(&finalized)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("cleat: workflow %d not found", id)
	}
	if err != nil {
		return err
	}
	if finalized != nil {
		return tx.Commit(ctx)
	}
	now := c.now()
	if _, err := tx.Exec(ctx, `
		UPDATE cleat_job
		SET state = 'cancelled', finalized_at = $2, unique_key = NULL
		WHERE workflow_id = $1 AND state NOT IN ('completed', 'cancelled', 'discarded')`,
		id, now); err != nil {
		return err
	}
	if err := c.reconcileWorkflow(ctx, tx, id); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}

func (c *Client) reconcileAndWake(ctx context.Context, id int64) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.reconcileWorkflow(ctx, tx, id); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}

// expireDeadlines discards eligible workflow tasks whose deadline has passed.
// The leader calls it from maintenance.
func (c *Client) expireDeadlines(ctx context.Context) error {
	if !c.isLeader() {
		return nil
	}
	rows, err := c.pool.Query(ctx, `
		SELECT DISTINCT workflow_id FROM cleat_job
		WHERE workflow_id IS NOT NULL
		  AND deadline_at IS NOT NULL
		  AND deadline_at <= $1
		  AND state IN ('available', 'scheduled', 'running', 'retryable', 'pending')`, c.now())
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		if err := c.reconcileAndWake(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// lockWorkflow takes the workflow row lock for the rest of tx. Every transaction
// that reconciles a workflow holds it, so two reconciles of one workflow run one
// after the other and the second sees what the first committed. A transaction
// that also writes task rows takes this lock before it writes them.
// A missing workflow row is not an error here.
func lockWorkflow(ctx context.Context, tx pgx.Tx, id int64) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM cleat_workflow WHERE id = $1 FOR UPDATE`, id)
	return err
}

// reconcileWorkflow applies deadlines, cancellations, and promotions until
// nothing changes, then finalizes the workflow when every task is terminal.
// Each pass resolves at least one more dependency level, so the loop ends.
func (c *Client) reconcileWorkflow(ctx context.Context, tx pgx.Tx, id int64) error {
	if err := lockWorkflow(ctx, tx, id); err != nil {
		return err
	}
	now := c.now()
	for {
		expired, err := c.expireOneWorkflow(ctx, tx, id, now)
		if err != nil {
			return err
		}
		cancelled, err := c.cancelBlockedTasks(ctx, tx, id, now)
		if err != nil {
			return err
		}
		promoted, err := c.promoteReadyTasks(ctx, tx, id, now)
		if err != nil {
			return err
		}
		if expired+cancelled+promoted == 0 {
			break
		}
	}
	return c.finishWorkflow(ctx, tx, id, now)
}

func (c *Client) expireOneWorkflow(ctx context.Context, tx pgx.Tx, id int64, now time.Time) (int, error) {
	rows, err := tx.Query(ctx, `
		UPDATE cleat_job SET
			state = 'discarded',
			finalized_at = $2,
			unique_key = NULL,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $2::timestamptz, 'error', 'deadline exceeded'::text))
		WHERE workflow_id = $1
		  AND deadline_at IS NOT NULL
		  AND deadline_at <= $2
		  AND state IN ('available', 'scheduled', 'running', 'retryable', 'pending')
		RETURNING id`, id, now)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var jobID int64
		if err := rows.Scan(&jobID); err != nil {
			return 0, err
		}
		ids = append(ids, jobID)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, jobID := range ids {
		if err := c.deadLetterTx(ctx, tx, jobID); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}

func (c *Client) cancelBlockedTasks(ctx context.Context, tx pgx.Tx, id int64, now time.Time) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH open AS MATERIALIZED (
			SELECT id, depends_on, after_failed
			FROM cleat_job
			WHERE workflow_id = $1
			  AND state IN ('pending', 'available', 'scheduled', 'retryable')
		),
		failed AS MATERIALIZED (
			SELECT task_name
			FROM cleat_job
			WHERE workflow_id = $1
			  AND task_name IS NOT NULL
			  AND state IN ('cancelled', 'discarded')
		),
		succeeded AS MATERIALIZED (
			SELECT task_name
			FROM cleat_job
			WHERE workflow_id = $1
			  AND task_name IS NOT NULL
			  AND state = 'completed'
		),
		reasons AS (
			-- A success dependency failed, so this task can never run.
			SELECT o.id, 1 AS rank, 'dependency failed'::text AS reason
			FROM open AS o
			CROSS JOIN LATERAL unnest(o.depends_on) AS dep(name)
			JOIN failed AS f ON f.task_name = dep.name
			WHERE NOT (dep.name = ANY(o.after_failed))
			UNION ALL
			-- A failure dependency completed, so this fallback is not needed.
			SELECT o.id, 2 AS rank, 'failure dependency completed'::text AS reason
			FROM open AS o
			CROSS JOIN LATERAL unnest(o.after_failed) AS fail(name)
			JOIN succeeded AS s ON s.task_name = fail.name
		),
		doomed AS MATERIALIZED (
			SELECT DISTINCT ON (id) id, reason
			FROM reasons
			ORDER BY id, rank
		)
		UPDATE cleat_job AS task
		SET state = 'cancelled',
			finalized_at = $2,
			unique_key = NULL,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $2::timestamptz, 'error', doomed.reason))
		FROM doomed
		WHERE task.id = doomed.id`, id, now)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (c *Client) promoteReadyTasks(ctx context.Context, tx pgx.Tx, id int64, now time.Time) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH pending AS MATERIALIZED (
			SELECT id, depends_on, after_failed, wait_signal
			FROM cleat_job
			WHERE workflow_id = $1 AND state = 'pending'
		),
		parents AS MATERIALIZED (
			SELECT task_name, state
			FROM cleat_job
			WHERE workflow_id = $1
			  AND task_name IS NOT NULL
			  AND state IN ('completed', 'cancelled', 'discarded')
		),
		blocked AS MATERIALIZED (
			SELECT p.id
			FROM pending AS p
			CROSS JOIN LATERAL unnest(p.depends_on) AS dep(name)
			LEFT JOIN parents AS parent
			  ON parent.task_name = dep.name AND parent.state = 'completed'
			WHERE parent.task_name IS NULL
			UNION ALL
			SELECT p.id
			FROM pending AS p
			CROSS JOIN LATERAL unnest(p.after_failed) AS fail(name)
			LEFT JOIN parents AS parent
			  ON parent.task_name = fail.name AND parent.state IN ('cancelled', 'discarded')
			WHERE parent.task_name IS NULL
		),
		ready AS MATERIALIZED (
			SELECT p.id
			FROM pending AS p
			WHERE (p.wait_signal IS NULL OR EXISTS (
			      SELECT 1 FROM cleat_signal s
			      WHERE s.workflow_id = $1 AND s.name = p.wait_signal
			  ))
			  AND NOT EXISTS (SELECT 1 FROM blocked b WHERE b.id = p.id)
		)
		UPDATE cleat_job AS task
		SET state = CASE
				WHEN task.scheduled_at <= $2 THEN 'available'::cleat_job_state
				ELSE 'scheduled'::cleat_job_state
			END,
			deadline_at = CASE
				WHEN task.timeout_ns IS NOT NULL AND task.deadline_at IS NULL
				THEN GREATEST(task.scheduled_at, $2) + (task.timeout_ns * interval '1 microsecond' / 1000)
				ELSE task.deadline_at
			END
		FROM ready
		WHERE task.id = ready.id`, id, now)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (c *Client) finishWorkflow(ctx context.Context, tx pgx.Tx, id int64, now time.Time) error {
	var open int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM cleat_job
		WHERE workflow_id = $1 AND state NOT IN ('completed', 'cancelled', 'discarded')`, id).Scan(&open); err != nil {
		return err
	}
	if open > 0 {
		return c.notifyWake(ctx, tx)
	}
	if _, err := tx.Exec(ctx, `UPDATE cleat_workflow SET finalized_at = $2 WHERE id = $1 AND finalized_at IS NULL`, id, now); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM cleat_job WHERE workflow_id = $1 AND ephemeral`, id)
	return err
}

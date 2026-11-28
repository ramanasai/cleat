package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ramanasai/cleat/internal/jobstate"
)

type storedJob struct {
	Job
	args          []byte
	ciphertext    []byte
	nonce         []byte
	kemParam      *string
	kemKeyID      *string
	kemCiphertext []byte
	sigParam      *string
	sigKeyID      *string
	signature     []byte
	digest        []byte
	maskText      *string
	slot          string
	dependsOn     []string
	ephemeral     bool
	workflowRef   *int64
	taskRef       *string
	// sequenced is true when the job has a sequence key, so finishing it may
	// release the next job in that sequence.
	sequenced bool
}

func (c *Client) lockJobs(ctx context.Context, queue string, limit int) ([]storedJob, error) {
	kinds := workerKinds(c.workers)
	if len(kinds) == 0 {
		return nil, nil
	}
	now := c.now()
	tags := c.fetchTags(queue)
	if c.ruleFromConfig(queue).active() {
		return c.lockSlow(ctx, queue, kinds, limit, now, tags)
	}
	return c.lockPlainOrSlow(ctx, queue, kinds, limit, now, tags)
}

func workerKinds(workers map[string]registered) []string {
	kinds := make([]string, 0, len(workers))
	for kind := range workers {
		kinds = append(kinds, kind)
	}
	return kinds
}

// beginClaim opens the transaction a claim runs in, with JIT compilation off.
// The planner overestimates the claim query's cost, so with JIT on, Postgres
// spends hundreds of milliseconds compiling a query that runs in well under one.
func (c *Client) beginClaim(ctx context.Context) (pgx.Tx, error) {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SET LOCAL jit = off`); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	return tx, nil
}

func (c *Client) lockPlainOrSlow(ctx context.Context, queue string, kinds []string, limit int, now time.Time, tags []string) ([]storedJob, error) {
	tx, err := c.beginClaim(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	jobs, blocked, limited, err := c.claimPlain(ctx, tx, queue, kinds, limit, now, tags)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	if limited {
		return c.lockSlow(ctx, queue, kinds, limit, now, tags)
	}
	if !blocked {
		return jobs, nil
	}
	return c.lockPlainRemainder(ctx, queue, kinds, jobs, limit, now, tags)
}

func (c *Client) lockPlainRemainder(ctx context.Context, queue string, kinds []string, jobs []storedJob, limit int, now time.Time, tags []string) ([]storedJob, error) {
	limit -= len(jobs)
	if limit <= 0 {
		return jobs, nil
	}
	more, err := c.lockSlow(ctx, queue, kinds, limit, now, tags)
	if err != nil {
		return nil, err
	}
	return append(jobs, more...), nil
}

type candidate struct {
	id        int64
	kind      string
	partition string
	unique    bool
}

type claimSeat struct {
	c       *Client
	claimed []string
	slot    string
}

func (s *claimSeat) take(slot string) {
	s.slot = slot
	if slot != "" {
		s.c.inflightAdd(slot, 1)
	}
}

func (s *claimSeat) undo() {
	if s.slot == "" {
		return
	}
	s.c.inflightAdd(s.slot, -1)
	s.slot = ""
}

func (s *claimSeat) keep() {
	if s.slot == "" {
		return
	}
	s.claimed = append(s.claimed, s.slot)
	s.slot = ""
}

func (s *claimSeat) releaseAll() {
	s.undo()
	for _, key := range s.claimed {
		s.c.inflightAdd(key, -1)
	}
	s.claimed = nil
}

func (c *Client) lockSlow(ctx context.Context, queue string, kinds []string, limit int, now time.Time, tags []string) ([]storedJob, error) {
	tx, err := c.beginClaim(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rule, err := c.loadRule(ctx, tx, queue)
	if err != nil {
		return nil, err
	}
	if rule.global > 0 {
		if err := c.lockQueue(ctx, tx, queue); err != nil {
			return nil, err
		}
	}
	seat := &claimSeat{c: c}
	tally := &claimTally{}
	var jobs []storedJob
	var skip skipSet
	// A partitioned rule can leave the first rows all in full partitions. Look
	// again past those rows and partitions, so one busy tenant or kind does not
	// block the others behind it.
	for round := 0; round < maxClaimRounds && len(jobs) < limit; round++ {
		ids, err := c.lockCandidates(ctx, tx, queue, kinds, limit-len(jobs), now, tags, rule, &skip)
		if err != nil {
			seat.releaseAll()
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		got, refused, err := c.claimCandidates(ctx, tx, queue, ids, rule, now, seat, tally)
		if err != nil {
			seat.releaseAll()
			return nil, err
		}
		jobs = append(jobs, got...)
		if len(refused) == 0 || !rule.partitioned() {
			break
		}
		for _, item := range ids {
			skip.ids = append(skip.ids, item.id)
		}
		for _, item := range refused {
			skip.kinds = append(skip.kinds, item.kind)
			skip.parts = append(skip.parts, item.partition)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		seat.releaseAll()
		return nil, err
	}
	return jobs, nil
}

// maxClaimRounds bounds how many times one claim looks past full partitions.
const maxClaimRounds = 8

// skipSet holds rows already looked at in this claim and partitions found full.
// kinds[i] and parts[i] describe one full partition.
type skipSet struct {
	ids   []int64
	kinds []string
	parts []string
}

func (c *Client) lockCandidates(ctx context.Context, tx pgx.Tx, queue string, kinds []string, limit int, now time.Time, tags []string, rule concRule, skip *skipSet) ([]candidate, error) {
	if skip.ids == nil {
		skip.ids = []int64{}
		skip.kinds = []string{}
		skip.parts = []string{}
	}
	rows, err := tx.Query(ctx, `
		SELECT id, kind, coalesce(partition_args, '{}'::jsonb)::text, unique_fingerprint IS NOT NULL
		FROM cleat_job
		WHERE queue = $1
		  AND state IN ('available', 'scheduled', 'retryable')
		  AND scheduled_at <= $2
		  AND kind = ANY($3)
		  AND NOT EXISTS (
		      SELECT 1 FROM cleat_queue q
		      WHERE q.name = cleat_job.queue AND q.paused_at IS NOT NULL
		  )
		  AND (
		      sequence_key IS NULL OR NOT EXISTS (
		          SELECT 1 FROM cleat_job earlier
		          WHERE earlier.sequence_key = cleat_job.sequence_key
		            AND (earlier.sequence_key, earlier.id) < (cleat_job.sequence_key, cleat_job.id)
		            AND earlier.state IN ('available', 'scheduled', 'running', 'retryable', 'pending')
		      )
		  )
		  AND (
		      batch_id IS NULL OR NOT EXISTS (
		          SELECT 1 FROM cleat_job mate
		          WHERE mate.batch_id = cleat_job.batch_id AND mate.state = 'pending'
		      )
		  )
		  AND (cardinality($5::text[]) = 0 OR tags && $5::text[])
		  AND NOT (id = ANY($6::bigint[]))
		  AND NOT EXISTS (
		      SELECT 1 FROM unnest($7::text[], $8::text[]) AS full_part(kind, part)
		      WHERE (NOT $9::bool OR full_part.kind = cleat_job.kind)
		        AND (NOT $10::bool OR full_part.part = coalesce(cleat_job.partition_args, '{}'::jsonb)::text)
		  )
		ORDER BY priority, scheduled_at, id
		LIMIT $4
		FOR UPDATE SKIP LOCKED`,
		queue, now, kinds, limit, tags, skip.ids, skip.kinds, skip.parts, rule.byKind, len(rule.byArgs) > 0)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.kind, &item.partition, &item.unique); err != nil {
			return nil, err
		}
		ids = append(ids, item)
	}
	return ids, rows.Err()
}

// claimCandidates claims the admitted candidates and returns the ones a
// concurrency limit refused.
func (c *Client) claimCandidates(ctx context.Context, tx pgx.Tx, queue string, ids []candidate, rule concRule, now time.Time, seat *claimSeat, tally *claimTally) ([]storedJob, []candidate, error) {
	var jobs []storedJob
	var refused []candidate
	for _, item := range ids {
		slot, admitted, err := c.admit(ctx, tx, queue, item.kind, item.partition, rule, tally)
		if err != nil {
			return nil, nil, err
		}
		if !admitted {
			refused = append(refused, item)
			continue
		}
		job, ok, err := c.claimCandidate(ctx, tx, item, slot, now, seat)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			tally.add(job.slot)
			jobs = append(jobs, job)
		}
	}
	return jobs, refused, nil
}

func (c *Client) claimCandidate(ctx context.Context, tx pgx.Tx, item candidate, slot string, now time.Time, seat *claimSeat) (storedJob, bool, error) {
	seat.take(slot)
	if !item.unique {
		return c.claimPlainRow(ctx, tx, item.id, now, seat)
	}
	return c.claimUniqueRow(ctx, tx, item.id, now, seat)
}

func (c *Client) claimPlainRow(ctx context.Context, tx pgx.Tx, id int64, now time.Time, seat *claimSeat) (storedJob, bool, error) {
	job, err := c.markRunning(ctx, tx, id, now)
	if err != nil {
		return storedJob{}, false, err
	}
	job.slot = seat.slot
	seat.keep()
	return job, true, nil
}

func (c *Client) claimUniqueRow(ctx context.Context, tx pgx.Tx, id int64, now time.Time, seat *claimSeat) (storedJob, bool, error) {
	if _, err := tx.Exec(ctx, `SAVEPOINT cleat_claim`); err != nil {
		return storedJob{}, false, err
	}
	job, err := c.markRunning(ctx, tx, id, now)
	if isUniqueViolation(err) {
		return c.discardClaim(ctx, tx, id, now, seat)
	}
	if err != nil {
		return storedJob{}, false, err
	}
	if _, err := tx.Exec(ctx, `RELEASE SAVEPOINT cleat_claim`); err != nil {
		return storedJob{}, false, err
	}
	job.slot = seat.slot
	seat.keep()
	return job, true, nil
}

func (c *Client) discardClaim(ctx context.Context, tx pgx.Tx, id int64, now time.Time, seat *claimSeat) (storedJob, bool, error) {
	seat.undo()
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT cleat_claim`); err != nil {
		return storedJob{}, false, err
	}
	if err := c.discardConflict(ctx, tx, id, now); err != nil {
		return storedJob{}, false, err
	}
	if _, err := tx.Exec(ctx, `RELEASE SAVEPOINT cleat_claim`); err != nil {
		return storedJob{}, false, err
	}
	return storedJob{}, false, nil
}

// claimPlain marks the leading non-unique jobs running in one statement.
// blocked is true when a unique job is next, so the caller claims that one itself.
func (c *Client) claimPlain(ctx context.Context, q db, queue string, kinds []string, limit int, now time.Time, tags []string) ([]storedJob, bool, bool, error) {
	rows, err := q.Query(ctx, `
		WITH gated AS (
			SELECT COALESCE((
				SELECT concurrency_set AND (COALESCE(concurrency_global, 0) > 0 OR COALESCE(concurrency_local, 0) > 0)
				FROM cleat_queue WHERE name = $1
			), false) AS active
		),
		locked AS (
			SELECT id, priority, scheduled_at, (unique_fingerprint IS NOT NULL) AS uniq
			FROM cleat_job
			WHERE NOT (SELECT active FROM gated)
			  AND queue = $1
			  AND state IN ('available', 'scheduled', 'retryable')
			  AND scheduled_at <= $2
			  AND kind = ANY($3)
			  AND NOT EXISTS (
			      SELECT 1 FROM cleat_queue q
			      WHERE q.name = cleat_job.queue AND q.paused_at IS NOT NULL
			  )
			  AND (
			      sequence_key IS NULL OR NOT EXISTS (
			          SELECT 1 FROM cleat_job earlier
			          WHERE earlier.sequence_key = cleat_job.sequence_key
			            AND (earlier.sequence_key, earlier.id) < (cleat_job.sequence_key, cleat_job.id)
			            AND earlier.state IN ('available', 'scheduled', 'running', 'retryable', 'pending')
			      )
			  )
			  AND (
			      batch_id IS NULL OR NOT EXISTS (
			          SELECT 1 FROM cleat_job mate
			          WHERE mate.batch_id = cleat_job.batch_id AND mate.state = 'pending'
			      )
			  )
			  AND (cardinality($7::text[]) = 0 OR tags && $7::text[])
			ORDER BY priority, scheduled_at, id
			LIMIT $4
			FOR UPDATE SKIP LOCKED
		),
		ranked AS (
			SELECT id, uniq, row_number() OVER (ORDER BY priority, scheduled_at, id) AS n
			FROM locked
		),
		claimable AS (
			SELECT id FROM ranked
			WHERE NOT uniq
			  AND n < COALESCE((SELECT min(n) FROM ranked WHERE uniq), 2147483647)
		),
		updated AS (
			UPDATE cleat_job AS j SET
				state = 'running',
				attempt = attempt + 1,
				attempted_at = $5,
				attempted_by = array_append(attempted_by, $6)
			FROM claimable
			WHERE j.id = claimable.id
			RETURNING j.id, j.kind, j.queue, j.priority, j.attempt, j.max_attempts, j.scheduled_at,
				j.args, j.args_ciphertext, j.args_nonce, j.args_digest,
				j.kem_param, j.kem_key_id, j.kem_ciphertext,
				j.sig_param, j.sig_key_id, j.signature,
				j.unique_fingerprint, j.unique_states::text,
				j.checkpoint, j.workflow_id, j.task_name, j.depends_on, j.ephemeral, j.tags,
				j.sequence_key IS NOT NULL AS sequenced
		)
		SELECT updated.id, updated.kind, updated.queue, updated.priority, updated.attempt, updated.max_attempts, updated.scheduled_at,
			updated.args, updated.args_ciphertext, updated.args_nonce, updated.args_digest,
			updated.kem_param, updated.kem_key_id, updated.kem_ciphertext,
			updated.sig_param, updated.sig_key_id, updated.signature,
			updated.unique_fingerprint, updated.unique_states,
			updated.checkpoint, updated.workflow_id, updated.task_name, updated.depends_on, updated.ephemeral, updated.tags,
			updated.sequenced, blocked.n, (SELECT active FROM gated)
		FROM (SELECT count(*)::int AS n FROM ranked WHERE uniq) AS blocked
		LEFT JOIN updated ON true`,
		queue, now, kinds, limit, now, c.id, tags)
	if err != nil {
		return nil, false, false, err
	}
	defer rows.Close()
	return readClaimed(rows)
}

func readClaimed(rows pgx.Rows) ([]storedJob, bool, bool, error) {
	var jobs []storedJob
	blocked := false
	limited := false
	for rows.Next() {
		job, rowBlocked, rowLimited, skip, err := scanClaimed(rows)
		if err != nil {
			return nil, false, false, err
		}
		blocked, limited = rowBlocked, rowLimited
		if skip {
			continue
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, false, false, err
	}
	return jobs, blocked, limited, nil
}

func scanClaimed(rows pgx.Rows) (storedJob, bool, bool, bool, error) {
	var id *int64
	var kind, queueName, kemParam, kemKeyID, sigParam, sigKeyID, maskText, taskName *string
	var priority, attempt, maxAttempts *int
	var scheduled *time.Time
	var args, ciphertext, nonce, digest, kemCiphertext, signature, fingerprint, checkpoint []byte
	var workflowID *int64
	var dependsOn, tags []string
	var ephemeral, sequenced *bool
	var blockedN int
	var gate bool
	if err := rows.Scan(
		&id, &kind, &queueName, &priority, &attempt, &maxAttempts, &scheduled,
		&args, &ciphertext, &nonce, &digest,
		&kemParam, &kemKeyID, &kemCiphertext,
		&sigParam, &sigKeyID, &signature,
		&fingerprint, &maskText,
		&checkpoint, &workflowID, &taskName, &dependsOn, &ephemeral, &tags,
		&sequenced, &blockedN, &gate,
	); err != nil {
		return storedJob{}, false, false, false, err
	}
	blocked, limited := blockedN > 0, gate
	if id == nil {
		return storedJob{}, blocked, limited, true, nil
	}
	job := storedJob{
		args:          args,
		ciphertext:    ciphertext,
		nonce:         nonce,
		digest:        digest,
		kemParam:      kemParam,
		kemKeyID:      kemKeyID,
		kemCiphertext: kemCiphertext,
		sigParam:      sigParam,
		sigKeyID:      sigKeyID,
		signature:     signature,
		fingerprint:   fingerprint,
		maskText:      maskText,
		dependsOn:     dependsOn,
		workflowRef:   workflowID,
		sequenced:     sequenced != nil && *sequenced,
		taskRef:       taskName,
	}
	job.ID = *id
	job.Kind = *kind
	job.Queue = *queueName
	job.Priority = *priority
	job.Attempt = *attempt
	job.MaxAttempts = *maxAttempts
	job.ScheduledAt = *scheduled
	job.Checkpoint = checkpoint
	job.Tags = tags
	if err := finishClaimed(&job, ephemeral, maskText, workflowID, taskName); err != nil {
		return storedJob{}, false, false, false, err
	}
	return job, blocked, limited, false, nil
}

func finishClaimed(job *storedJob, ephemeral *bool, maskText *string, workflowID *int64, taskName *string) error {
	if ephemeral != nil {
		job.ephemeral = *ephemeral
	}
	if err := applyClaimMask(job, maskText); err != nil {
		return err
	}
	if workflowID != nil {
		job.WorkflowID = *workflowID
	}
	if taskName != nil {
		job.TaskName = *taskName
	}
	return nil
}

func applyClaimMask(job *storedJob, maskText *string) error {
	if maskText == nil {
		return nil
	}
	mask, err := jobstate.Parse(*maskText)
	if err != nil {
		return err
	}
	job.uniqueStates = mask
	return nil
}

func (c *Client) markRunning(ctx context.Context, tx pgx.Tx, id int64, now time.Time) (storedJob, error) {
	var job storedJob
	err := tx.QueryRow(ctx, `
		UPDATE cleat_job SET
			state = 'running',
			attempt = attempt + 1,
			attempted_at = $2,
			attempted_by = array_append(attempted_by, $3),
			unique_key = CASE WHEN unique_fingerprint IS NOT NULL THEN unique_fingerprint ELSE unique_key END
		WHERE id = $1
		RETURNING id, kind, queue, priority, attempt, max_attempts, scheduled_at,
			args, args_ciphertext, args_nonce, args_digest,
			kem_param, kem_key_id, kem_ciphertext,
			sig_param, sig_key_id, signature,
			unique_fingerprint, unique_states::text,
			checkpoint, workflow_id, task_name, depends_on, ephemeral, tags,
			sequence_key IS NOT NULL`,
		id, now, c.id,
	).Scan(
		&job.ID, &job.Kind, &job.Queue, &job.Priority, &job.Attempt, &job.MaxAttempts, &job.ScheduledAt,
		&job.args, &job.ciphertext, &job.nonce, &job.digest,
		&job.kemParam, &job.kemKeyID, &job.kemCiphertext,
		&job.sigParam, &job.sigKeyID, &job.signature,
		&job.fingerprint, &job.maskText,
		&job.Checkpoint, &job.workflowRef, &job.taskRef, &job.dependsOn, &job.ephemeral, &job.Tags,
		&job.sequenced,
	)
	if err != nil {
		return storedJob{}, err
	}
	if job.maskText != nil {
		mask, err := jobstate.Parse(*job.maskText)
		if err != nil {
			return storedJob{}, err
		}
		job.uniqueStates = mask
	}
	if job.workflowRef != nil {
		job.WorkflowID = *job.workflowRef
	}
	if job.taskRef != nil {
		job.TaskName = *job.taskRef
	}
	return job, nil
}

func (c *Client) discardConflict(ctx context.Context, tx pgx.Tx, id int64, now time.Time) error {
	_, err := tx.Exec(ctx, `
		UPDATE cleat_job SET
			state = 'discarded',
			finalized_at = $2,
			unique_key = NULL,
			errors = errors || jsonb_build_array(jsonb_build_object('at', $2::timestamptz, 'error', $3::text))
		WHERE id = $1 AND state <> 'discarded'`,
		id, now, uniqueRetryConflictText)
	if err != nil {
		return err
	}
	if err := c.releaseSequence(ctx, tx, id); err != nil {
		return err
	}
	return c.deadLetterTx(ctx, tx, id)
}

package core

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// The claim and retention queries can read their indexes in order instead of
// sorting or scanning every row of a state.
func TestHotPathIndexesAreUsable(t *testing.T) {
	reset(t)
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// A realistic shape: many recent completed rows, a few expired ones, and a due backlog.
	for _, stmt := range []string{
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args)
		 SELECT 'completed', 1, 'k', 'default', now(), now(), '{}' FROM generate_series(1, 20000)`,
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args)
		 SELECT 'completed', 1, 'k', 'default', now(), now() - interval '2 days', '{}' FROM generate_series(1, 10)`,
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, priority, scheduled_at, args)
		 SELECT 'available', 1, 'k', 'default', 1 + n % 4, now() - n * interval '1 second', '{}' FROM generate_series(1, 5000) AS n`,
		`ANALYZE cleat_job`,
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	plan := func(query string) string {
		rows, err := tx.Query(ctx, "EXPLAIN "+query)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var b strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			b.WriteString(line + "\n")
		}
		return b.String()
	}
	claim := plan(`
		SELECT id FROM cleat_job
		WHERE queue = 'default' AND state IN ('available', 'scheduled', 'retryable') AND scheduled_at <= now()
		ORDER BY priority, scheduled_at, id LIMIT 10`)
	if !strings.Contains(claim, "cleat_job_due") || strings.Contains(claim, "Sort") {
		t.Fatalf("claim plan:\n%s", claim)
	}
	retain := plan(`
		SELECT id FROM cleat_job
		WHERE state = 'completed' AND queue = 'default' AND finalized_at < now() - interval '1 day' LIMIT 5000`)
	if !strings.Contains(retain, "cleat_job_finalized") {
		t.Fatalf("retention plan:\n%s", retain)
	}
}

// A claim on a large table must stay in milliseconds. With JIT on, Postgres
// compiled the claim query on every call (about 340ms) because the planner
// overestimates its cost.
func TestClaimStaysFastOnALargeTable(t *testing.T) {
	reset(t)
	ctx := context.Background()
	w := NewWorkers()
	for _, k := range []string{"ok", "seq", "wf"} {
		if err := w.Add(k, func(context.Context, *Job) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	c := newDev(t, Config{Workers: w})
	for _, stmt := range []string{
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args) SELECT 'available', 1, 'ok', 'default', now() - n * interval '1 ms', '{}' FROM generate_series(1, 40000) n`,
		// Sequence rows are the oldest due rows. Only the head of each of the 5 keys
		// may run; insert stores the rest as pending, so a claim never walks them.
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args, sequence_key) SELECT CASE WHEN n <= 5 THEN 'available'::cleat_job_state ELSE 'pending'::cleat_job_state END, 1, 'seq', 'default', now() - interval '1 day' + n * interval '1 ms', '{}', decode(md5((n % 5)::text), 'hex') FROM generate_series(1, 10000) n`,
		`INSERT INTO cleat_workflow (id) SELECT generate_series(1, 3000)`,
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args, workflow_id, task_name) SELECT 'pending', 1, 'wf', 'default', now(), '{}', 1 + n % 3000, 't' || n FROM generate_series(1, 15000) n`,
		// History: finished sequence and batch rows, which retention has not yet deleted.
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args, sequence_key) SELECT 'completed', 1, 'seq', 'default', now() - interval '1 hour', now(), '{}', decode(md5((n % 5)::text), 'hex') FROM generate_series(1, 150000) n`,
		`INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args, batch_id) SELECT 'completed', 1, 'ok', 'default', now() - interval '1 hour', now(), '{}', 'b' || (n % 5000) FROM generate_series(1, 30000) n`,
		`ANALYZE cleat_job`,
	} {
		if _, err := testPool.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	// The finished history was inserted after the open rows, so put it first by id,
	// the way it is in a running system: open sequence rows are newer than history.
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET id = id + 1000000 WHERE state IN ('available', 'pending')`); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `ANALYZE cleat_job`); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("CLEAT_SHOW_PLAN") == "1" {
		rows, err := testPool.Query(ctx, `EXPLAIN ANALYZE
			SELECT id FROM cleat_job
			WHERE queue = 'default' AND state IN ('available', 'scheduled', 'retryable') AND scheduled_at <= now() AND kind = ANY('{ok,seq,wf}')
			  AND (sequence_key IS NULL OR NOT EXISTS (SELECT 1 FROM cleat_job earlier WHERE earlier.sequence_key = cleat_job.sequence_key AND (earlier.sequence_key, earlier.id) < (cleat_job.sequence_key, cleat_job.id) AND earlier.state IN ('available', 'scheduled', 'running', 'retryable', 'pending')))
			  AND (batch_id IS NULL OR NOT EXISTS (SELECT 1 FROM cleat_job mate WHERE mate.batch_id = cleat_job.batch_id AND mate.state = 'pending'))
			ORDER BY priority, scheduled_at, id LIMIT 8`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			_ = rows.Scan(&line)
			t.Log(line)
		}
		rows.Close()
	}
	var times []time.Duration
	for range 5 {
		start := time.Now()
		jobs, err := c.lockJobs(ctx, DefaultQueue, 8)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 8 {
			t.Fatalf("claimed %d", len(jobs))
		}
		times = append(times, time.Since(start))
	}
	slices.Sort(times)
	if median := times[2]; median > 100*time.Millisecond {
		t.Fatalf("median claim took %v on a 245k-row table: %v", median, times)
	}
}

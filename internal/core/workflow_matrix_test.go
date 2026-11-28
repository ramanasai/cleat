package core

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestWorkflowMatrixMillion loads a 1000 by 1000 dependency grid and checks
// every cell. A cell is eligible only when the neighbor to the left and the
// neighbor above, when they exist, are completed.
//
//	CLEAT_MATRIX=1 go test ./internal/core/ -run TestWorkflowMatrixMillion -count=1 -timeout 30m
func TestWorkflowMatrixMillion(t *testing.T) {
	if os.Getenv("CLEAT_MATRIX") == "" {
		t.Skip("set CLEAT_MATRIX=1 to validate 1000000 workflow tasks")
	}
	const side = 1000
	const tasks = side * side

	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{PollInterval: time.Hour})

	var id int64
	if err := testPool.QueryRow(ctx, `INSERT INTO cleat_workflow DEFAULT VALUES RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	tag, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (
			state, max_attempts, scheduled_at, priority, args, kind, queue,
			workflow_id, task_name, depends_on
		)
		SELECT
			'pending'::cleat_job_state,
			25,
			$2,
			1,
			'{}'::jsonb,
			'matrix',
			'default',
			$1,
			format('r%s_c%s', r, c),
			CASE
				WHEN r = 0 AND c = 0 THEN ARRAY[]::text[]
				WHEN r = 0 THEN ARRAY[format('r0_c%s', c - 1)]
				WHEN c = 0 THEN ARRAY[format('r%s_c0', r - 1)]
				ELSE ARRAY[format('r%s_c%s', r, c - 1), format('r%s_c%s', r - 1, c)]
			END
		FROM generate_series(0, $3) AS r
		CROSS JOIN generate_series(0, $3) AS c`,
		id, client.now(), side-1)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != tasks {
		t.Fatalf("inserted %d tasks", tag.RowsAffected())
	}
	t.Logf("inserted %d tasks in %s", tasks, time.Since(started).Round(time.Millisecond))
	if _, err := testPool.Exec(ctx, `ANALYZE cleat_job`); err != nil {
		t.Fatal(err)
	}

	if err := reconcile(ctx, client, id); err != nil {
		t.Fatal(err)
	}
	completed := map[[2]int]bool{}
	validateMatrix(t, ctx, id, side, completed)
	t.Logf("wave 0: only r0_c0 eligible, checked %d cells in %s", tasks, time.Since(started).Round(time.Millisecond))

	completeCell(t, ctx, id, 0, 0, client.now())
	completed[[2]int{0, 0}] = true
	if err := reconcile(ctx, client, id); err != nil {
		t.Fatal(err)
	}
	validateMatrix(t, ctx, id, side, completed)
	t.Logf("wave 1: r0_c1 and r1_c0 eligible")

	completeCell(t, ctx, id, 0, 1, client.now())
	completeCell(t, ctx, id, 1, 0, client.now())
	completed[[2]int{0, 1}] = true
	completed[[2]int{1, 0}] = true
	if err := reconcile(ctx, client, id); err != nil {
		t.Fatal(err)
	}
	validateMatrix(t, ctx, id, side, completed)
	t.Logf("wave 2: r0_c2, r1_c1, and r2_c0 eligible, full matrix valid in %s", time.Since(started).Round(time.Millisecond))
}

func reconcile(ctx context.Context, client *Client, id int64) error {
	tx, err := testPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SET LOCAL work_mem = '256MB'`); err != nil {
		return err
	}
	if err := client.reconcileWorkflow(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func completeCell(t *testing.T, ctx context.Context, id int64, r, c int, now time.Time) {
	t.Helper()
	tag, err := testPool.Exec(ctx, `
		UPDATE cleat_job
		SET state = 'completed', finalized_at = $3
		WHERE workflow_id = $1 AND task_name = $2 AND state = 'available'`,
		id, cellName(r, c), now)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("complete %s affected %d", cellName(r, c), tag.RowsAffected())
	}
}

func validateMatrix(t *testing.T, ctx context.Context, id int64, side int, completed map[[2]int]bool) {
	t.Helper()
	rows, err := testPool.Query(ctx, `
		SELECT task_name, state, depends_on
		FROM cleat_job WHERE workflow_id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[[2]int]bool{}
	counts := map[string]int{}
	for rows.Next() {
		var name, state string
		var deps []string
		if err := rows.Scan(&name, &state, &deps); err != nil {
			t.Fatal(err)
		}
		r, c, err := parseCell(name)
		if err != nil {
			t.Fatalf("task %s: %v", name, err)
		}
		if r < 0 || c < 0 || r >= side || c >= side {
			t.Fatalf("task %s outside the %d grid", name, side)
		}
		if seen[[2]int{r, c}] {
			t.Fatalf("duplicate cell %s", name)
		}
		seen[[2]int{r, c}] = true
		wantDeps := matrixDeps(r, c)
		if strings.Join(deps, ",") != strings.Join(wantDeps, ",") {
			t.Fatalf("%s deps %v, want %v", name, deps, wantDeps)
		}
		want := matrixState(r, c, completed)
		if state != want {
			t.Fatalf("%s state %s, want %s", name, state, want)
		}
		counts[state]++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != side*side {
		t.Fatalf("saw %d cells, want %d", len(seen), side*side)
	}
	t.Logf("counts %v", counts)
}

func matrixDeps(r, c int) []string {
	switch {
	case r == 0 && c == 0:
		return nil
	case r == 0:
		return []string{cellName(0, c-1)}
	case c == 0:
		return []string{cellName(r-1, 0)}
	default:
		return []string{cellName(r, c-1), cellName(r-1, c)}
	}
}

func matrixState(r, c int, completed map[[2]int]bool) string {
	if completed[[2]int{r, c}] {
		return StateCompleted
	}
	if r > 0 && !completed[[2]int{r - 1, c}] {
		return StatePending
	}
	if c > 0 && !completed[[2]int{r, c - 1}] {
		return StatePending
	}
	return StateAvailable
}

func cellName(r, c int) string {
	return fmt.Sprintf("r%d_c%d", r, c)
}

func parseCell(name string) (int, int, error) {
	rPart, cPart, ok := strings.Cut(strings.TrimPrefix(name, "r"), "_c")
	if !ok {
		return 0, 0, fmt.Errorf("bad name")
	}
	r, err := strconv.Atoi(rPart)
	if err != nil {
		return 0, 0, err
	}
	c, err := strconv.Atoi(cPart)
	if err != nil {
		return 0, 0, err
	}
	return r, c, nil
}

package core

import (
	"context"
	"testing"
	"time"
)

// Retention keeps a completed parent while its workflow is open, because a
// pending sibling still needs its state and output.
func TestRetentionKeepsTasksOfAnOpenWorkflow(t *testing.T) {
	reset(t)
	ctx := context.Background()
	leader := newDev(t, Config{CompletedRetention: time.Millisecond})
	if ok, err := leader.elect(ctx); err != nil || !ok {
		t.Fatalf("elect %v %v", ok, err)
	}
	flow, err := leader.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "fast", Kind: "step"},
		{Name: "slow", Kind: "step"},
		{Name: "join", Kind: "step", DependsOn: []string{"fast", "slow"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'completed', finalized_at = now() - interval '2 days', job_output = '{"n":1}'
		WHERE workflow_id = $1 AND task_name = 'fast'`, flow.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args)
		VALUES ('completed', 1, 'loose', 'default', now(), now() - interval '2 days', '{}')`); err != nil {
		t.Fatal(err)
	}
	if err := reconcile(ctx, leader, flow.ID); err != nil {
		t.Fatal(err)
	}
	if err := leader.retain(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "loose") != 0 {
		t.Fatal("retention kept an expired job outside any workflow")
	}
	got, _ := taskStates(t, leader, flow.ID)
	if got["fast"] != StateCompleted {
		t.Fatalf("retention deleted a task of an open workflow: %v", got)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'completed', finalized_at = now()
		WHERE workflow_id = $1 AND task_name = 'slow'`, flow.ID); err != nil {
		t.Fatal(err)
	}
	if err := reconcile(ctx, leader, flow.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = taskStates(t, leader, flow.ID)
	if got["join"] != StateAvailable {
		t.Fatalf("join was not released: %v", got)
	}
}

// Retention removes a finished workflow and its signals once its tasks are gone,
// and keeps a workflow that is still open.
func TestRetentionPrunesFinishedWorkflows(t *testing.T) {
	reset(t)
	ctx := context.Background()
	leader := newDev(t, Config{CompletedRetention: time.Millisecond})
	if ok, err := leader.elect(ctx); err != nil || !ok {
		t.Fatalf("elect %v %v", ok, err)
	}
	done, err := leader.InsertWorkflow(ctx, []WorkflowTask{{Name: "only", Kind: "step"}})
	if err != nil {
		t.Fatal(err)
	}
	open, err := leader.InsertWorkflow(ctx, []WorkflowTask{{Name: "only", Kind: "step"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{done.ID, open.ID} {
		if err := leader.Signal(ctx, id, "go", nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'completed', finalized_at = now() - interval '2 days'
		WHERE workflow_id = $1`, done.ID); err != nil {
		t.Fatal(err)
	}
	if err := reconcile(ctx, leader, done.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_workflow SET finalized_at = now() - interval '2 days' WHERE id = $1`, done.ID); err != nil {
		t.Fatal(err)
	}
	if err := leader.retain(ctx); err != nil {
		t.Fatal(err)
	}
	count := func(query string, id int64) int {
		var n int
		if err := testPool.QueryRow(ctx, query, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(`SELECT count(*) FROM cleat_workflow WHERE id = $1`, done.ID) + count(`SELECT count(*) FROM cleat_signal WHERE workflow_id = $1`, done.ID); n != 0 {
		t.Fatalf("finished workflow left %d rows", n)
	}
	if count(`SELECT count(*) FROM cleat_workflow WHERE id = $1`, open.ID) != 1 || count(`SELECT count(*) FROM cleat_signal WHERE workflow_id = $1`, open.ID) != 1 {
		t.Fatal("open workflow or its signal was pruned")
	}
}

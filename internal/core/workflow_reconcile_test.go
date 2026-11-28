package core

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func taskStates(t *testing.T, client *Client, id int64) (map[string]string, bool) {
	t.Helper()
	status, err := client.WorkflowStatus(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, task := range status.Tasks {
		got[task.Name] = task.State
	}
	return got, status.Open
}

// Two parents finish in overlapping transactions. Without the workflow lock,
// each reconcile sees the other parent still running and the join stays pending.
func TestConcurrentParentsPromoteTheJoin(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "x", Kind: "step"},
		{Name: "y", Kind: "step"},
		{Name: "z", Kind: "step", DependsOn: []string{"x", "y"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'running', attempt = 1
		WHERE workflow_id = $1 AND task_name IN ('x', 'y')`, flow.ID); err != nil {
		t.Fatal(err)
	}
	// Write the task row first, then reconcile, so the test checks that
	// reconcileWorkflow takes the workflow lock on its own.
	finish := func(tx pgx.Tx, name string) error {
		if _, err := tx.Exec(ctx, `
			UPDATE cleat_job SET state = 'completed', finalized_at = now()
			WHERE workflow_id = $1 AND task_name = $2`, flow.ID, name); err != nil {
			return err
		}
		return client.reconcileWorkflow(ctx, tx, flow.ID)
	}

	first, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Rollback(ctx)
	if err := finish(first, "x"); err != nil {
		t.Fatal(err)
	}

	var second atomic.Bool
	done := make(chan error, 1)
	go func() {
		tx, err := testPool.Begin(ctx)
		if err != nil {
			done <- err
			return
		}
		defer tx.Rollback(ctx)
		if err := finish(tx, "y"); err != nil {
			done <- err
			return
		}
		second.Store(true)
		done <- tx.Commit(ctx)
	}()

	time.Sleep(200 * time.Millisecond)
	if second.Load() {
		t.Fatal("second reconcile did not wait for the workflow lock")
	}
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, _ := taskStates(t, client, flow.ID)
	if got["z"] != StateAvailable {
		t.Fatalf("join state %q, want available (all %v)", got["z"], got)
	}
}

// A fallback task is not needed when the task it guards succeeds.
func TestAfterFailedIsCancelledWhenTheDependencySucceeds(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "a", Kind: "step"},
		{Name: "alt", Kind: "step", AfterFailed: []string{"a"}},
		{Name: "afterAlt", Kind: "step", DependsOn: []string{"alt"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'completed', finalized_at = now()
		WHERE workflow_id = $1 AND task_name = 'a'`, flow.ID); err != nil {
		t.Fatal(err)
	}
	if err := reconcile(ctx, client, flow.ID); err != nil {
		t.Fatal(err)
	}
	got, open := taskStates(t, client, flow.ID)
	if got["alt"] != StateCancelled || got["afterAlt"] != StateCancelled || open {
		t.Fatalf("states %v open %v", got, open)
	}
}

// A failure deep in a long chain cancels every task below it in one reconcile.
func TestFailureCascadesThroughALongChain(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	const depth = 60
	tasks := []WorkflowTask{{Name: "t0", Kind: "step"}}
	for i := 1; i < depth; i++ {
		tasks = append(tasks, WorkflowTask{Name: fmt.Sprintf("t%d", i), Kind: "step", DependsOn: []string{fmt.Sprintf("t%d", i-1)}})
	}
	flow, err := client.InsertWorkflow(ctx, tasks)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'discarded', finalized_at = now()
		WHERE workflow_id = $1 AND task_name = 't0'`, flow.ID); err != nil {
		t.Fatal(err)
	}
	if err := reconcile(ctx, client, flow.ID); err != nil {
		t.Fatal(err)
	}
	got, open := taskStates(t, client, flow.ID)
	for i := 1; i < depth; i++ {
		if name := fmt.Sprintf("t%d", i); got[name] != StateCancelled {
			t.Fatalf("%s is %s", name, got[name])
		}
	}
	if open {
		t.Fatal("workflow still open")
	}
}

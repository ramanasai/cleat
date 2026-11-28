package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestWorkflowStatusAndCancel(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "parent", Kind: "step"},
		{Name: "child", Kind: "step", DependsOn: []string{"parent"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	status, err := client.WorkflowStatus(ctx, flow.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !status.Open || len(status.Tasks) != 2 || status.Tasks[0].State != StateAvailable || status.Tasks[1].State != StatePending {
		t.Fatalf("status %+v", status)
	}
	if err := client.CancelWorkflow(ctx, flow.ID); err != nil {
		t.Fatal(err)
	}
	status, err = client.WorkflowStatus(ctx, flow.ID)
	if err != nil {
		t.Fatal(err)
	}
	if status.Open || status.FinalizedAt == nil {
		t.Fatalf("status %+v", status)
	}
	for _, task := range status.Tasks {
		if task.State != StateCancelled {
			t.Fatalf("task %+v", task)
		}
	}
}

func TestWorkflowFailureTakesTheOtherPath(t *testing.T) {
	reset(t)
	ctx := context.Background()
	checker := newDev(t, Config{})
	if _, err := checker.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "a", Kind: "step", DependsOn: []string{"b"}, AfterFailed: []string{"b"}},
	}); err == nil {
		t.Fatal("a task named the same dependency twice")
	}
	var mu sync.Mutex
	var ran []string
	workers := NewWorkers()
	if err := workers.Add("step", func(_ context.Context, job *Job) error {
		if job.TaskName == "bad" {
			return errors.New("nope")
		}
		mu.Lock()
		ran = append(ran, job.TaskName)
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "bad", Kind: "step", MaxAttempts: 1},
		{Name: "child", Kind: "step", DependsOn: []string{"bad"}},
		{Name: "alt", Kind: "step", AfterFailed: []string{"bad"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		status, err := client.WorkflowStatus(context.Background(), flow.ID)
		if err != nil || status.Open {
			return false
		}
		got := map[string]string{}
		for _, task := range status.Tasks {
			got[task.Name] = task.State
		}
		return got["bad"] == StateDiscarded && got["child"] == StateCancelled && got["alt"] == StateCompleted
	})
	status, err := client.WorkflowStatus(ctx, flow.ID)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, task := range status.Tasks {
		got[task.Name] = task.State
	}
	if got["bad"] != StateDiscarded || got["child"] != StateCancelled || got["alt"] != StateCompleted {
		t.Fatalf("states %v", got)
	}
}

func TestWorkflowTaskDeadline(t *testing.T) {
	reset(t)
	ctx := context.Background()
	release := make(chan struct{})
	workers := NewWorkers()
	if err := workers.Add("slow", func(ctx context.Context, job *Job) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer close(release)
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "slow", Kind: "slow", Timeout: 100 * time.Millisecond},
		{Name: "next", Kind: "slow", DependsOn: []string{"slow"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		status, err := client.WorkflowStatus(context.Background(), flow.ID)
		if err != nil {
			return false
		}
		got := map[string]string{}
		for _, task := range status.Tasks {
			got[task.Name] = task.State
		}
		return got["slow"] == StateDiscarded && got["next"] == StateCancelled && !status.Open
	})
}

// Retrying one task cannot restore a workflow whose dependents already moved on.
func TestRetryRejectsWorkflowTask(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{{Name: "only", Kind: "step"}})
	if err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := testPool.QueryRow(ctx, `
		UPDATE cleat_job SET state = 'discarded', finalized_at = now()
		WHERE workflow_id = $1 RETURNING id`, flow.ID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := client.Retry(ctx, id); err == nil {
		t.Fatal("Retry accepted a workflow task")
	}
	if state, _, _, _ := jobRow(t, id); state != StateDiscarded {
		t.Fatalf("task state %s", state)
	}
}

// A task's timeout starts when it becomes eligible. A task still waiting for
// its signal is not discarded, and once signalled it can still time out.
func TestTimeoutWaitsForEligibility(t *testing.T) {
	reset(t)
	ctx := context.Background()
	release := make(chan struct{})
	defer close(release)
	workers := NewWorkers()
	if err := workers.Add("hang", func(ctx context.Context, job *Job) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "gated", Kind: "hang", WaitSignal: "go", Timeout: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	if got, _ := taskStates(t, client, flow.ID); got["gated"] != StatePending {
		t.Fatalf("waiting task is %s before its signal", got["gated"])
	}
	if err := client.Signal(ctx, flow.ID, "go", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		got, open := taskStates(t, client, flow.ID)
		return got["gated"] == StateDiscarded && !open
	})
}

package core

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestWorkflowOutputSignalAndCycle(t *testing.T) {
	reset(t)
	ctx := context.Background()
	rejectWorkflowCycle(t, ctx)
	var mu sync.Mutex
	var ran []string
	workers := NewWorkers()
	if err := workers.Add("step", workflowStep(&mu, &ran)); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "parent", Kind: "step"},
		{Name: "child", Kind: "step", DependsOn: []string{"parent"}},
		{Name: "gated", Kind: "step", WaitSignal: "go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitRan(t, &mu, &ran, "parent", "child")
	assertGatedPending(t, ctx, flow.ID)
	if err := client.Signal(ctx, flow.ID, "go", []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	waitRan(t, &mu, &ran, "parent", "child", "gated")
}

func rejectWorkflowCycle(t *testing.T, ctx context.Context) {
	t.Helper()
	checker, err := New(testPool, Config{Profile: ProfileDev})
	if err != nil {
		t.Fatal(err)
	}
	_, err = checker.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "a", Kind: "step", DependsOn: []string{"b"}},
		{Name: "b", Kind: "step", DependsOn: []string{"a"}},
	})
	if err == nil {
		t.Fatal("cycle was accepted")
	}
}

func workflowStep(mu *sync.Mutex, ran *[]string) Handler {
	return func(_ context.Context, job *Job) error {
		if job.TaskName == "parent" {
			job.Output = []byte(`{"ready":true}`)
		}
		if err := childInput(job); err != nil {
			return err
		}
		mu.Lock()
		*ran = append(*ran, job.TaskName)
		mu.Unlock()
		return nil
	}
}

func childInput(job *Job) error {
	if job.TaskName != "child" {
		return nil
	}
	if !bytes.Contains(job.Inputs["parent"], []byte(`ready`)) {
		return errors.New("missing parent output")
	}
	return nil
}

func waitRan(t *testing.T, mu *sync.Mutex, ran *[]string, want ...string) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return sameRun(*ran, want)
	})
}

func sameRun(ran, want []string) bool {
	if len(ran) != len(want) {
		return false
	}
	for i := range want {
		if ran[i] != want[i] {
			return false
		}
	}
	return true
}

func assertGatedPending(t *testing.T, ctx context.Context, flow int64) {
	t.Helper()
	var gated string
	err := testPool.QueryRow(ctx, `SELECT state FROM cleat_job WHERE workflow_id = $1 AND task_name = 'gated'`, flow).Scan(&gated)
	if err != nil {
		t.Fatal(err)
	}
	if gated != StatePending {
		t.Fatalf("gated state %s", gated)
	}
}

func TestSignalToUnknownWorkflowFails(t *testing.T) {
	reset(t)
	client := newDev(t, Config{})
	if err := client.Signal(context.Background(), 987654321, "go", nil); err == nil {
		t.Fatal("signal to a missing workflow was accepted")
	}
}

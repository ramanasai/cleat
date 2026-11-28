package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Insert rejects every input it cannot store or run correctly, and accepts the
// boundary values just inside each limit.
func TestInsertValidationEdges(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true})
	long := func(n int) string { return strings.Repeat("k", n) }
	many := func(n int) []string {
		var out []string
		for i := range n {
			out = append(out, "t"+strings.Repeat("x", i+1))
		}
		return out
	}
	cases := []struct {
		name string
		kind string
		args string
		opts *InsertOpts
		ok   bool
	}{
		{"plain", "k", `{}`, nil, true},
		{"empty args", "k", ``, nil, true},
		{"array args", "k", `[1,2]`, nil, true},
		{"kind 127 bytes", long(127), `{}`, nil, true},
		{"kind 128 bytes", long(128), `{}`, nil, false},
		{"empty kind", "", `{}`, nil, false},
		{"kind with tab", "a\tb", `{}`, nil, false},
		{"kind with DEL", "a\x7fb", `{}`, nil, false},
		{"kind with accent", "café", `{}`, nil, true},
		{"invalid JSON", "k", `{"a":`, nil, false},
		{"duplicate key", "k", `{"a":1,"a":2}`, nil, false},
		{"invalid UTF-8", "k", "{\"a\":\"\xff\"}", nil, false},
		{"non-JSON space", "k", "\v{}", nil, false},
		{"queue star", "k", `{}`, &InsertOpts{Queue: "*"}, false},
		{"queue 127 bytes", "k", `{}`, &InsertOpts{Queue: long(127)}, true},
		{"queue 128 bytes", "k", `{}`, &InsertOpts{Queue: long(128)}, false},
		{"queue with newline", "k", `{}`, &InsertOpts{Queue: "a\nb"}, false},
		{"priority 4", "k", `{}`, &InsertOpts{Priority: 4}, true},
		{"priority 5", "k", `{}`, &InsertOpts{Priority: 5}, false},
		{"priority -1", "k", `{}`, &InsertOpts{Priority: -1}, false},
		{"max attempts 32767", "k", `{}`, &InsertOpts{MaxAttempts: 32767}, true},
		{"max attempts 32768", "k", `{}`, &InsertOpts{MaxAttempts: 32768}, false},
		{"max attempts -1", "k", `{}`, &InsertOpts{MaxAttempts: -1}, false},
		{"16 tags", "k", `{}`, &InsertOpts{Tags: many(16)}, true},
		{"17 tags", "k", `{}`, &InsertOpts{Tags: many(17)}, false},
		{"duplicate tag", "k", `{}`, &InsertOpts{Tags: []string{"a", "a"}}, false},
		{"empty tag", "k", `{}`, &InsertOpts{Tags: []string{""}}, false},
		{"tag 128 bytes", "k", `{}`, &InsertOpts{Tags: []string{long(128)}}, false},
		{"hold with batch", "k", `{}`, &InsertOpts{Hold: true, BatchID: "b"}, true},
		{"hold without batch", "k", `{}`, &InsertOpts{Hold: true}, false},
		{"past schedule", "k", `{}`, &InsertOpts{ScheduledAt: time.Now().Add(-time.Hour)}, true},
		{"sequence without key", "k", `{}`, &InsertOpts{Sequence: &SequenceOpts{ByKind: true}}, false},
		{"unique by args without key", "k", `{}`, &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}, false},
	}
	for _, tc := range cases {
		_, err := client.Insert(ctx, tc.kind, []byte(tc.args), tc.opts)
		if tc.ok && err != nil {
			t.Errorf("%s: rejected: %v", tc.name, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
	// A past schedule is due now, so it is available, not scheduled.
	res, err := client.Insert(ctx, "k", []byte(`{}`), &InsertOpts{ScheduledAt: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := jobRow(t, res.ID); state != StateAvailable {
		t.Fatalf("past schedule state %s", state)
	}
}

func TestWorkflowValidationEdges(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true})
	cases := []struct {
		name  string
		tasks []WorkflowTask
	}{
		{"no tasks", nil},
		{"empty name", []WorkflowTask{{Name: "", Kind: "k"}}},
		{"duplicate name", []WorkflowTask{{Name: "a", Kind: "k"}, {Name: "a", Kind: "k"}}},
		{"unknown dependency", []WorkflowTask{{Name: "a", Kind: "k", DependsOn: []string{"b"}}}},
		{"self dependency", []WorkflowTask{{Name: "a", Kind: "k", DependsOn: []string{"a"}}}},
		{"cycle", []WorkflowTask{{Name: "a", Kind: "k", DependsOn: []string{"b"}}, {Name: "b", Kind: "k", DependsOn: []string{"a"}}}},
		{"cycle through after-failed", []WorkflowTask{{Name: "a", Kind: "k", AfterFailed: []string{"b"}}, {Name: "b", Kind: "k", DependsOn: []string{"a"}}}},
		{"both lists", []WorkflowTask{{Name: "a", Kind: "k"}, {Name: "b", Kind: "k", DependsOn: []string{"a"}, AfterFailed: []string{"a"}}}},
		{"bad kind", []WorkflowTask{{Name: "a", Kind: "x\ny"}}},
		{"bad args", []WorkflowTask{{Name: "a", Kind: "k", Args: []byte(`{`)}}},
		{"negative timeout", []WorkflowTask{{Name: "a", Kind: "k", Timeout: -time.Second}}},
	}
	for _, tc := range cases {
		if _, err := client.InsertWorkflow(ctx, tc.tasks); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
	var rows int
	if err := testPool.QueryRow(ctx, `SELECT (SELECT count(*) FROM cleat_job) + (SELECT count(*) FROM cleat_workflow)`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("a rejected workflow left %d rows", rows)
	}
	// A wide and deep workflow is accepted and resolves.
	var tasks []WorkflowTask
	for i := range 300 {
		task := WorkflowTask{Name: fmt.Sprintf("t%d", i), Kind: "k"}
		if i > 0 {
			task.DependsOn = []string{tasks[i-1].Name, tasks[0].Name}
			if i == 1 {
				task.DependsOn = []string{tasks[0].Name}
			}
		}
		tasks = append(tasks, task)
	}
	if _, err := client.InsertWorkflow(ctx, tasks); err != nil {
		t.Fatalf("300-task workflow: %v", err)
	}
}

// Calls on missing, terminal, or stopped things return errors or no-ops, never
// panics or hangs.
func TestControlCallEdges(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	const missing = 987654321
	if err := client.Cancel(ctx, missing); err == nil {
		t.Error("Cancel of a missing job succeeded")
	}
	if err := client.Retry(ctx, missing); err == nil {
		t.Error("Retry of a missing job succeeded")
	}
	if _, err := client.Wait(ctx, missing); err == nil {
		t.Error("Wait on a missing job succeeded")
	}
	if _, err := client.Load(ctx, missing); err == nil {
		t.Error("Load of a missing job succeeded")
	}
	if err := client.CancelWorkflow(ctx, missing); err == nil {
		t.Error("CancelWorkflow of a missing workflow succeeded")
	}
	if _, err := client.WorkflowStatus(ctx, missing); err == nil {
		t.Error("WorkflowStatus of a missing workflow succeeded")
	}
	if err := client.Signal(ctx, 1, "", nil); err == nil {
		t.Error("Signal with no name succeeded")
	}
	if err := client.ReleaseBatch(ctx, ""); err == nil {
		t.Error("ReleaseBatch with no id succeeded")
	}
	if err := client.ReleaseBatch(ctx, "nobody"); err != nil {
		t.Errorf("ReleaseBatch of an empty batch: %v", err)
	}
	if err := client.SetConcurrency(ctx, DefaultQueue, Concurrency{Global: -1}); err == nil {
		t.Error("negative concurrency accepted")
	}
	if err := client.SetConcurrency(ctx, "*", Concurrency{Global: 1}); err == nil {
		t.Error("concurrency on * accepted")
	}

	// Terminal jobs.
	done, err := client.Insert(ctx, "k", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Cancel(ctx, done.ID); err != nil {
		t.Fatal(err)
	}
	if err := client.Cancel(ctx, done.ID); err == nil {
		t.Error("cancelling a cancelled job succeeded")
	}
	if err := client.Retry(ctx, done.ID); err == nil {
		t.Error("Retry of a cancelled job succeeded")
	}
	if state, err := client.Wait(ctx, done.ID); err != nil || state != StateCancelled {
		t.Errorf("Wait on cancelled job = %q, %v", state, err)
	}

	// Wait respects its context.
	open, err := client.Insert(ctx, "k", []byte(`{}`), &InsertOpts{ScheduledAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err := client.Wait(short, open.ID); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Wait past its deadline returned %v", err)
	}

	// Workflow cancel twice is a no-op the second time.
	flow, err := client.InsertWorkflow(ctx, []WorkflowTask{{Name: "a", Kind: "k"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CancelWorkflow(ctx, flow.ID); err != nil {
		t.Fatal(err)
	}
	if err := client.CancelWorkflow(ctx, flow.ID); err != nil {
		t.Errorf("second CancelWorkflow: %v", err)
	}
	if err := client.Signal(ctx, flow.ID, "late", []byte(`{`)); err == nil {
		t.Error("Signal with invalid JSON accepted")
	}
	if err := client.Signal(ctx, flow.ID, "late", nil); err != nil {
		t.Errorf("Signal to a finalized workflow: %v", err)
	}
}

// Start and Stop in any order never hang or fail.
func TestStartStopEdges(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	stop := func() error {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return client.Stop(c)
	}
	if err := stop(); err != nil {
		t.Errorf("Stop before Start: %v", err)
	}
	for range 3 {
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			t.Errorf("second Start: %v", err)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if err := stop(); err != nil {
			t.Errorf("second Stop: %v", err)
		}
	}
}

// Cancelling the context given to Start stops fetching. A later Start must
// fetch again instead of returning early as if the client were still running.
func TestStartAfterItsContextWasCancelled(t *testing.T) {
	reset(t)
	ctx := context.Background()
	ran := make(chan int64, 4)
	workers := NewWorkers()
	if err := workers.Add("k", func(_ context.Context, job *Job) error {
		ran <- job.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	first, cancel := context.WithCancel(ctx)
	if err := client.Start(first); err != nil {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(100 * time.Millisecond)
	job, err := client.Insert(ctx, "k", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-ran:
		if id != job.ID {
			t.Fatalf("ran job %d, want %d", id, job.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start after a cancelled Start context did not run the job")
	}
}

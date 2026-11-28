// Workflow failure shows the other path, status, and cancel.
// AfterFailed runs when the named task is discarded. CancelWorkflow stops an
// open workflow.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/workflowfail
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ramanasai/cleat"
	"github.com/ramanasai/cleat/examples/internal/run"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := run.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := run.ClearKind(ctx, pool, "step"); err != nil {
		log.Fatal(err)
	}

	ran := make(chan string, 1)
	workers := cleat.NewWorkers()
	if err := workers.Add("step", func(ctx context.Context, job *cleat.Job) error {
		if job.TaskName == "bad" {
			return errors.New("nope")
		}
		ran <- job.TaskName
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := run.Dev(pool, workers, nil)
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	flow, err := client.InsertWorkflow(ctx, []cleat.WorkflowTask{
		{Name: "bad", Kind: "step", MaxAttempts: 1},
		{Name: "child", Kind: "step", DependsOn: []string{"bad"}},
		{Name: "alt", Kind: "step", AfterFailed: []string{"bad"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	select {
	case name := <-ran:
		if name != "alt" {
			log.Fatalf("ran %s", name)
		}
	case <-ctx.Done():
		log.Fatal("failure path did not run")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, err := client.WorkflowStatus(ctx, flow.ID)
		if err != nil {
			log.Fatal(err)
		}
		if !status.Open {
			fmt.Printf("workflow %d finalized\n", flow.ID)
			for _, task := range status.Tasks {
				fmt.Printf("  %s %s\n", task.Name, task.State)
			}
			break
		}
		if time.Now().After(deadline) {
			log.Fatal("workflow stayed open")
		}
		time.Sleep(20 * time.Millisecond)
	}

	stopped, err := client.InsertWorkflow(ctx, []cleat.WorkflowTask{
		{Name: "one", Kind: "idle"},
		{Name: "two", Kind: "idle", DependsOn: []string{"one"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.CancelWorkflow(ctx, stopped.ID); err != nil {
		log.Fatal(err)
	}
	status, err := client.WorkflowStatus(ctx, stopped.ID)
	if err != nil {
		log.Fatal(err)
	}
	if status.Open {
		log.Fatal("cancelled workflow is still open")
	}
	log.Printf("workflow %d cancelled", stopped.ID)
}

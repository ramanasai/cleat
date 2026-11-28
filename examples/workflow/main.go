// Workflow waits for a completed dependency and for a named signal. The child
// reads the parent's JSON output from Job.Inputs.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/workflow
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/ramanasai/cleat"
	"github.com/ramanasai/cleat/examples/internal/run"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := run.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := run.ClearKind(ctx, pool, "step"); err != nil {
		log.Fatal(err)
	}

	var mu sync.Mutex
	var ran []string
	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("step", func(ctx context.Context, job *cleat.Job) error {
		if job.TaskName == "parent" {
			job.Output = []byte(`{"ready":true}`)
		}
		if job.TaskName == "child" {
			var output map[string]bool
			if err := json.Unmarshal(job.Inputs["parent"], &output); err != nil {
				return err
			}
			if !output["ready"] {
				return errors.New("parent was not ready")
			}
		}
		mu.Lock()
		ran = append(ran, job.TaskName)
		if len(ran) == 3 {
			close(done)
		}
		mu.Unlock()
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
		{Name: "parent", Kind: "step", Args: []byte(`{}`)},
		{Name: "child", Kind: "step", Args: []byte(`{}`), DependsOn: []string{"parent"}},
		{Name: "gated", Kind: "step", Args: []byte(`{}`), WaitSignal: "go"},
	})
	if err != nil {
		log.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n := len(ran)
		mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			log.Fatal("parent and child did not finish")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := client.Signal(ctx, flow.ID, "go", []byte(`{"by":"example"}`)); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("signal did not release the gated task")
	}
	log.Printf("workflow %d ran %v", flow.ID, ran)
}

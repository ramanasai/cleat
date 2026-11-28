// Concurrency keeps a global cap of one running job for the queue. MaxWorkers is
// higher, so the cap is the concurrency rule and not the process slot count.
// SetConcurrency stores the same rule for every client.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/concurrency
package main

import (
	"context"
	"encoding/json"
	"log"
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
	if err := run.ClearKind(ctx, pool, "limited"); err != nil {
		log.Fatal(err)
	}

	release := make(chan struct{})
	started := make(chan struct{}, 2)
	workers := cleat.NewWorkers()
	if err := workers.Add("limited", func(ctx context.Context, job *cleat.Job) error {
		var body struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal(job.Args, &body); err != nil {
			return err
		}
		started <- struct{}{}
		if body.N == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := run.Dev(pool, workers, map[string]cleat.QueueConfig{
		"default": {MaxWorkers: 4},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.SetConcurrency(ctx, "default", cleat.Concurrency{Global: 1, Local: 1}); err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	if _, err := client.Insert(ctx, "limited", []byte(`{"n":1}`), nil); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Insert(ctx, "limited", []byte(`{"n":2}`), nil); err != nil {
		log.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		log.Fatal("first job did not start")
	}
	select {
	case <-started:
		log.Fatal("second job ran beside the global limit")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case <-started:
	case <-ctx.Done():
		log.Fatal("second job did not start after the first finished")
	}
	log.Print("global limit held at one running job")
}

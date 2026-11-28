// Dead-letter copies a discarded job onto the named queue with one attempt.
// The original row stays discarded. The copy is not copied again.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/deadletter
package main

import (
	"context"
	"errors"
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
	if err := run.ClearKind(ctx, pool, "explode"); err != nil {
		log.Fatal(err)
	}

	copied := make(chan int64, 1)
	workers := cleat.NewWorkers()
	if err := workers.Add("explode", func(ctx context.Context, job *cleat.Job) error {
		if job.Queue == "failed" {
			copied <- job.ID
			return nil
		}
		return errors.New("permanent failure")
	}); err != nil {
		log.Fatal(err)
	}
	client, err := cleat.New(pool, cleat.Config{
		Profile:         cleat.ProfileDev,
		Workers:         workers,
		DeadLetterQueue: "failed",
		Queues: map[string]cleat.QueueConfig{
			"default": {MaxWorkers: 2},
			"failed":  {MaxWorkers: 2},
		},
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	original, err := client.Insert(ctx, "explode", []byte(`{"id":"bad"}`), &cleat.InsertOpts{MaxAttempts: 1})
	if err != nil {
		log.Fatal(err)
	}
	var copyID int64
	select {
	case copyID = <-copied:
	case <-ctx.Done():
		log.Fatal("discarded job was not copied")
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT state FROM cleat_job WHERE id = $1`, original.ID).Scan(&state); err != nil {
		log.Fatal(err)
	}
	if state != "discarded" {
		log.Fatalf("original state %s", state)
	}
	log.Printf("job %d discarded, copy %d ran on failed", original.ID, copyID)
}

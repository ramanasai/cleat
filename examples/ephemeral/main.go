// Ephemeral deletes the job row in the transaction that completes it.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/ephemeral
package main

import (
	"context"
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
	if err := run.ClearKind(ctx, pool, "ping"); err != nil {
		log.Fatal(err)
	}

	done := make(chan int64, 1)
	workers := cleat.NewWorkers()
	if err := workers.Add("ping", func(ctx context.Context, job *cleat.Job) error {
		done <- job.ID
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

	result, err := client.Insert(ctx, "ping", []byte(`{}`), &cleat.InsertOpts{Ephemeral: true})
	if err != nil {
		log.Fatal(err)
	}
	select {
	case id := <-done:
		if id != result.ID {
			log.Fatalf("worked %d, inserted %d", id, result.ID)
		}
	case <-ctx.Done():
		log.Fatal("ephemeral job was not worked")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE id = $1`, result.ID).Scan(&n); err != nil {
			log.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			log.Fatal("completed ephemeral row is still stored")
		}
		time.Sleep(20 * time.Millisecond)
	}
	log.Printf("job %d was deleted on completion", result.ID)
}

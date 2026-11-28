// Insert-only enqueues from one client. A second client in the same process works
// the job. The insert-only client does not listen, fetch, or lead.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/insertonly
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
	if err := run.ClearKind(ctx, pool, "publish"); err != nil {
		log.Fatal(err)
	}

	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("publish", func(ctx context.Context, job *cleat.Job) error {
		close(done)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	worker, err := run.Dev(pool, workers, nil)
	if err != nil {
		log.Fatal(err)
	}
	producer, err := cleat.New(pool, cleat.Config{Profile: cleat.ProfileDev, InsertOnly: true})
	if err != nil {
		log.Fatal(err)
	}
	if err := producer.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := worker.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer worker.Stop(context.Background())

	if _, err := producer.Insert(ctx, "publish", []byte(`{"id":"post-1"}`), nil); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("worker did not see the insert-only job")
	}
	log.Print("insert-only client enqueued, worker client ran the job")
}

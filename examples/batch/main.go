// Batch inserts two held jobs in one transaction. They stay pending, and the
// batch is not fetched, until ReleaseBatch.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/batch
package main

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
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
	if err := run.ClearKind(ctx, pool, "notify"); err != nil {
		log.Fatal(err)
	}

	var ran atomic.Int32
	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("notify", func(ctx context.Context, job *cleat.Job) error {
		if ran.Add(1) == 2 {
			close(done)
		}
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

	batchID := fmt.Sprintf("group-%d", time.Now().UnixNano())
	hold := &cleat.InsertOpts{BatchID: batchID, Hold: true}
	if _, err := client.InsertMany(ctx, []cleat.BatchItem{
		{Kind: "notify", Args: []byte(`{"n":1}`), Opts: hold},
		{Kind: "notify", Args: []byte(`{"n":2}`), Opts: hold},
	}); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
		log.Fatal("held batch ran before release")
	case <-time.After(200 * time.Millisecond):
	}
	if err := client.ReleaseBatch(ctx, batchID); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("released batch was not worked")
	}
	log.Printf("batch %s ran after release", batchID)
}

// Checkpoint saves progress during a failed attempt. The retry receives those
// bytes on Job.Checkpoint and continues. The first failure waits about a second.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/checkpoint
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
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := run.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := run.ClearKind(ctx, pool, "upload"); err != nil {
		log.Fatal(err)
	}

	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("upload", func(ctx context.Context, job *cleat.Job) error {
		if len(job.Checkpoint) == 0 {
			if err := cleat.SaveCheckpoint(ctx, []byte("page-2")); err != nil {
				return err
			}
			return errors.New("connection lost")
		}
		if string(job.Checkpoint) != "page-2" {
			return errors.New("unexpected checkpoint")
		}
		close(done)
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
	if _, err := client.Insert(ctx, "upload", []byte(`{"file":"a"}`), &cleat.InsertOpts{MaxAttempts: 3}); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("job did not resume from the checkpoint")
	}
	log.Print("resumed from page-2")
}

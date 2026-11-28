// Retry shows a failure that is tried again, a snooze that keeps the attempt, and
// a cancel of a job that is not due yet.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/retry
package main

import (
	"context"
	"errors"
	"log"
	"sync/atomic"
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
	for _, kind := range []string{"flaky", "wait", "later"} {
		if err := run.ClearKind(ctx, pool, kind); err != nil {
			log.Fatal(err)
		}
	}

	var tries atomic.Int32
	retried := make(chan struct{})
	snoozed := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("flaky", func(ctx context.Context, job *cleat.Job) error {
		if tries.Add(1) == 1 {
			return errors.New("upstream timeout")
		}
		close(retried)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	var waited atomic.Bool
	if err := workers.Add("wait", func(ctx context.Context, job *cleat.Job) error {
		if !waited.Swap(true) {
			return cleat.Snooze(200 * time.Millisecond)
		}
		close(snoozed)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	if err := workers.Add("later", func(ctx context.Context, job *cleat.Job) error {
		log.Fatal("cancelled job ran")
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

	if _, err := client.Insert(ctx, "flaky", []byte(`{}`), &cleat.InsertOpts{MaxAttempts: 2}); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Insert(ctx, "wait", []byte(`{}`), nil); err != nil {
		log.Fatal(err)
	}
	later, err := client.Insert(ctx, "later", []byte(`{}`), &cleat.InsertOpts{ScheduledAt: time.Now().Add(time.Hour)})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Cancel(ctx, later.ID); err != nil {
		log.Fatal(err)
	}

	select {
	case <-retried:
	case <-ctx.Done():
		log.Fatal("failed job was not retried")
	}
	select {
	case <-snoozed:
	case <-ctx.Done():
		log.Fatal("snoozed job did not return")
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT state FROM cleat_job WHERE id = $1`, later.ID).Scan(&state); err != nil {
		log.Fatal(err)
	}
	if state != "cancelled" {
		log.Fatalf("state %s", state)
	}
	log.Print("retried, snoozed, and cancelled")
}

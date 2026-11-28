// Queues shows a named queue, priority order, and pause. Priority 1 runs before
// priority 4. A paused queue is not fetched until Resume.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/queues
package main

import (
	"context"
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
	for _, kind := range []string{"rank", "mail"} {
		if err := run.ClearKind(ctx, pool, kind); err != nil {
			log.Fatal(err)
		}
	}

	var mu sync.Mutex
	var order []int
	ranked := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("rank", func(ctx context.Context, job *cleat.Job) error {
		mu.Lock()
		order = append(order, job.Priority)
		if len(order) == 2 {
			close(ranked)
		}
		mu.Unlock()
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	mailed := make(chan struct{})
	if err := workers.Add("mail", func(ctx context.Context, job *cleat.Job) error {
		close(mailed)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := run.Dev(pool, workers, map[string]cleat.QueueConfig{
		"default": {MaxWorkers: 1},
		"mail":    {MaxWorkers: 2},
	})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Insert(ctx, "rank", []byte(`{}`), &cleat.InsertOpts{Priority: 4}); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Insert(ctx, "rank", []byte(`{}`), &cleat.InsertOpts{Priority: 1}); err != nil {
		log.Fatal(err)
	}
	if err := client.Pause(ctx, "mail"); err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())
	if _, err := client.Insert(ctx, "mail", []byte(`{"to":"a@example.com"}`), &cleat.InsertOpts{Queue: "mail"}); err != nil {
		log.Fatal(err)
	}

	select {
	case <-ranked:
	case <-ctx.Done():
		log.Fatal("priority jobs were not worked")
	}
	mu.Lock()
	first := order[0]
	mu.Unlock()
	if first != 1 {
		log.Fatalf("priority order %v", order)
	}
	select {
	case <-mailed:
		log.Fatal("paused queue was fetched")
	case <-time.After(150 * time.Millisecond):
	}
	if err := client.Resume(ctx, "mail"); err != nil {
		log.Fatal(err)
	}
	select {
	case <-mailed:
	case <-ctx.Done():
		log.Fatal("resumed queue was not fetched")
	}
	log.Printf("priority order %v, mail ran after resume", order)
}

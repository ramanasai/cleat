// Sequence runs one job at a time for a tenant, in insertion order. A different
// tenant runs alongside the blocked one.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/sequence
package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	if err := run.ClearKind(ctx, pool, "bill"); err != nil {
		log.Fatal(err)
	}

	tenant := fmt.Sprintf("tenant-%d", time.Now().UnixNano())
	release := make(chan struct{})
	started := make(chan int, 2)
	workers := cleat.NewWorkers()
	if err := workers.Add("bill", func(ctx context.Context, job *cleat.Job) error {
		var body struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal(job.Args, &body); err != nil {
			return err
		}
		if body.N == 1 {
			started <- body.N
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		}
		started <- body.N
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := cleat.New(pool, cleat.Config{
		Profile:       cleat.ProfileDev,
		Workers:       workers,
		Queues:        map[string]cleat.QueueConfig{"default": {MaxWorkers: 4}},
		PollInterval:  20 * time.Millisecond,
		UniquenessKey: []byte("example-uniqueness-key"),
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	opts := &cleat.InsertOpts{Sequence: &cleat.SequenceOpts{ByArgs: []string{"tenant"}}}
	first := fmt.Appendf(nil, `{"tenant":"%s","n":1}`, tenant)
	second := fmt.Appendf(nil, `{"tenant":"%s","n":2}`, tenant)
	if _, err := client.Insert(ctx, "bill", first, opts); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Insert(ctx, "bill", second, opts); err != nil {
		log.Fatal(err)
	}
	select {
	case got := <-started:
		if got != 1 {
			log.Fatalf("first running job was %d", got)
		}
	case <-ctx.Done():
		log.Fatal("first sequenced job did not start")
	}
	select {
	case got := <-started:
		log.Fatalf("job %d ran before the first finished", got)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case got := <-started:
		if got != 2 {
			log.Fatalf("second job was %d", got)
		}
	case <-ctx.Done():
		log.Fatal("second sequenced job did not start")
	}
	log.Printf("tenant %s ran in order", tenant)
}

// Unique rejects a second job with the same canonical arguments while the first
// still holds the key. The digest is HMAC-SHA256, including in the production profile.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/unique
package main

import (
	"context"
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

	workers := cleat.NewWorkers()
	if err := workers.Add("charge", func(ctx context.Context, job *cleat.Job) error { return nil }); err != nil {
		log.Fatal(err)
	}
	client, err := cleat.New(pool, cleat.Config{
		Profile:       cleat.ProfileDev,
		Workers:       workers,
		UniquenessKey: []byte("example-uniqueness-key"),
		PollInterval:  time.Hour,
	})
	if err != nil {
		log.Fatal(err)
	}

	args := fmt.Appendf(nil, `{"invoice":"inv_%d"}`, time.Now().UnixNano())
	opts := &cleat.InsertOpts{Unique: &cleat.UniqueOpts{ByArgs: true}}
	first, err := client.Insert(ctx, "charge", args, opts)
	if err != nil {
		log.Fatal(err)
	}
	second, err := client.Insert(ctx, "charge", args, opts)
	if err != nil {
		log.Fatal(err)
	}
	if !second.Duplicate || second.ID != first.ID {
		log.Fatalf("second insert id %d duplicate %v, first %d", second.ID, second.Duplicate, first.ID)
	}
	log.Printf("duplicate of job %d", first.ID)
}

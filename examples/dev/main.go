// Dev inserts one plaintext job and works it in this process.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/dev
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
	if err := run.ClearKind(ctx, pool, "send-email"); err != nil {
		log.Fatal(err)
	}

	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("send-email", func(ctx context.Context, job *cleat.Job) error {
		fmt.Printf("sent %s\n", job.Args)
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

	if _, err := client.Insert(ctx, "send-email", []byte(`{"to":"a@example.com"}`), nil); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("job was not worked")
	}
}

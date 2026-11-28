// Periodic runs a durable schedule. The first time this process leads, RunOnStart
// inserts one job. The next run is stored in cleat_periodic_schedule, so a later
// leader catches up once instead of skipping every missed boundary.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/periodic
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
	if err := run.ClearKind(ctx, pool, "sweep"); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM cleat_periodic_schedule WHERE name = 'sweep-example'`); err != nil {
		log.Fatal(err)
	}

	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("sweep", func(ctx context.Context, job *cleat.Job) error {
		close(done)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := cleat.New(pool, cleat.Config{
		Profile: cleat.ProfileDev,
		Workers: workers,
		Periodic: []cleat.Periodic{{
			Name:       "sweep-example",
			Kind:       "sweep",
			Args:       []byte(`{"scope":"daily"}`),
			Every:      time.Hour,
			RunOnStart: true,
			Durable:    true,
		}},
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("durable schedule did not insert")
	}
	log.Print("durable schedule inserted one sweep")
}

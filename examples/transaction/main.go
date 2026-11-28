// Transaction stores the business row and the job in one commit. The completion
// callback marks the invoice paid in the same transaction that completes the job.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/transaction
package main

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5"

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
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS example_invoice (
			id text PRIMARY KEY,
			paid boolean NOT NULL DEFAULT false
		)`); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO example_invoice (id, paid) VALUES ('inv_1', false) ON CONFLICT (id) DO UPDATE SET paid = false`); err != nil {
		log.Fatal(err)
	}
	if err := run.ClearKind(ctx, pool, "charge"); err != nil {
		log.Fatal(err)
	}

	workers := cleat.NewWorkers()
	if err := workers.AddComplete("charge", func(ctx context.Context, job *cleat.Job) error {
		return nil
	}, func(ctx context.Context, tx pgx.Tx, job *cleat.Job) error {
		_, err := tx.Exec(ctx, `UPDATE example_invoice SET paid = true WHERE id = 'inv_1'`)
		return err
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

	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := client.InsertTx(ctx, tx, "charge", []byte(`{"invoice":"inv_1"}`), nil); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		var paid bool
		if err := pool.QueryRow(ctx, `SELECT paid FROM example_invoice WHERE id = 'inv_1'`).Scan(&paid); err != nil {
			log.Fatal(err)
		}
		if paid {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			log.Fatal("invoice was not marked paid")
		}
		time.Sleep(20 * time.Millisecond)
	}
	log.Print("invoice inv_1 paid")
}

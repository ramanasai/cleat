package core

import (
	"context"
	"testing"
	"time"
)

func TestBatchHoldAndInsertMany(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("piece", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.InsertManyTx(ctx, tx, []BatchItem{
		{Kind: "piece", Args: []byte(`{"n":1}`)},
		{Kind: "piece", Args: []byte(`{"n":2}`)},
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t); n != 0 {
		t.Fatalf("rolled back batch left %d jobs", n)
	}
	held := &InsertOpts{BatchID: "group-1", Hold: true}
	if _, err := client.InsertMany(ctx, []BatchItem{
		{Kind: "piece", Args: []byte(`{"n":1}`), Opts: held},
		{Kind: "piece", Args: []byte(`{"n":2}`), Opts: held},
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	var pending int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE batch_id = 'group-1' AND state = 'pending'`).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 2 {
		t.Fatalf("pending %d", pending)
	}
	if err := client.ReleaseBatch(ctx, "group-1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		var done int
		if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM cleat_job WHERE batch_id = 'group-1' AND state = 'completed'`).Scan(&done); err != nil {
			return false
		}
		return done == 2
	})
}

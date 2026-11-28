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

// InsertMany stores all items or none, and a duplicate inside the same call
// resolves to the first item's row.
func TestInsertManyIsAtomic(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true, UniquenessKey: []byte("many-uniqueness-key")})
	_, err := client.InsertMany(ctx, []BatchItem{
		{Kind: "a", Args: []byte(`{"n":1}`)},
		{Kind: "a", Args: []byte(`{"n":2}`)},
		{Kind: "a", Args: []byte(`{"n":`)},
	})
	if err == nil {
		t.Fatal("InsertMany with a bad item succeeded")
	}
	if n := countJobs(t); n != 0 {
		t.Fatalf("a failed InsertMany left %d rows", n)
	}
	unique := &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}
	res, err := client.InsertMany(ctx, []BatchItem{
		{Kind: "u", Args: []byte(`{"k":1}`), Opts: unique},
		{Kind: "u", Args: []byte(`{"k":1}`), Opts: unique},
		{Kind: "u", Args: []byte(`{"k":2}`), Opts: unique},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 3 || res[0].Duplicate || !res[1].Duplicate || res[1].ID != res[0].ID || res[2].Duplicate {
		t.Fatalf("results %+v %+v %+v", res[0], res[1], res[2])
	}
	if n := countJobs(t); n != 2 {
		t.Fatalf("%d rows, want 2", n)
	}
	if _, err := client.InsertMany(ctx, nil); err == nil {
		t.Fatal("empty InsertMany succeeded")
	}
}

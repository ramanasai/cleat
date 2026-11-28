package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestUniqueJobs(t *testing.T) {
	reset(t)
	ctx := context.Background()
	key := []byte("0123456789abcdef0123456789abcdef")
	workers := NewWorkers()
	if err := workers.Add("reconcile", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("fail", func(context.Context, *Job) error { return errors.New("fail") }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers:       workers,
		UniquenessKey: key,
		Queues:        map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}},
	})
	byArgs := &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}

	first, err := client.Insert(ctx, "reconcile", []byte(`{"account":1}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "reconcile", []byte(`{"account":1}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("duplicate = %+v", second)
	}
	other, err := client.Insert(ctx, "reconcile", []byte(`{"account":2}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	if other.Duplicate || other.ID == first.ID {
		t.Fatalf("different args = %+v", other)
	}

	left, err := client.Insert(ctx, "reconcile", []byte(`{"b":1,"a":2}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	right, err := client.Insert(ctx, "reconcile", []byte(`{"a":2,"b":1}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	if !right.Duplicate || right.ID != left.ID {
		t.Fatalf("key order did not conflict: %+v vs %d", right, left.ID)
	}

	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateCompleted
	})
	again, err := client.Insert(ctx, "reconcile", []byte(`{"account":1}`), byArgs)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Duplicate || again.ID != first.ID {
		t.Fatalf("completed job did not conflict: %+v", again)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
}

func TestDiscardedUniqueAllowsAnother(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("fail", func(context.Context, *Job) error { return errors.New("fail") }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers:       workers,
		UniquenessKey: []byte("0123456789abcdef0123456789abcdef"),
	})
	opts := &InsertOpts{MaxAttempts: 1, Unique: &UniqueOpts{ByArgs: true}}
	first, err := client.Insert(ctx, "fail", []byte(`{"account":9}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateDiscarded
	})
	second, err := client.Insert(ctx, "fail", []byte(`{"account":9}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if second.Duplicate || second.ID == first.ID {
		t.Fatalf("discarded job still conflicted: %+v", second)
	}
}

func TestUniquePeriodBucket(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	clock := time.Date(2026, 6, 1, 15, 21, 0, 0, time.UTC)
	client.cfg.Now = func() time.Time { return clock }
	opts := &InsertOpts{Unique: &UniqueOpts{ByPeriod: 15 * time.Minute}}
	first, err := client.Insert(ctx, "sweep", []byte(`{}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "sweep", []byte(`{}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("same period inserted a second job: %+v", second)
	}
	clock = clock.Add(15 * time.Minute)
	third, err := client.Insert(ctx, "sweep", []byte(`{}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if third.Duplicate {
		t.Fatal("next period was treated as a duplicate")
	}
}

func TestRetryDiscardedWhenUniqueKeyHeld(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var calls []int64
	workers := NewWorkers()
	if err := workers.Add("seq", func(_ context.Context, job *Job) error {
		calls = append(calls, job.ID)
		return errors.New("boom")
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers:       workers,
		UniquenessKey: []byte("0123456789abcdef0123456789abcdef"),
		Rand:          constReader(0),
		Queues:        map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}},
	})
	opts := &InsertOpts{MaxAttempts: 5, Unique: &UniqueOpts{
		ByArgs: true,
		States: []string{StateAvailable, StateScheduled, StateRunning, StatePending},
	}}
	first, err := client.Insert(ctx, "seq", []byte(`{"id":1}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateRetryable
	})
	// Pause before the retry becomes due. Otherwise the worker can run the
	// second insert and clear its key before the first job is claimed again.
	if err := client.Pause(ctx, DefaultQueue); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateRetryable
	})
	held := *opts
	held.ScheduledAt = time.Now().Add(time.Hour)
	second, err := client.Insert(ctx, "seq", []byte(`{"id":1}`), &held)
	if err != nil {
		t.Fatal(err)
	}
	if second.Duplicate {
		t.Fatal("retryable job outside the conflict set still blocked the insert")
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET scheduled_at = $2 WHERE id = $1`, first.ID, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := client.Resume(ctx, DefaultQueue); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateDiscarded
	})
	var errorsText string
	var attempt int
	if err := testPool.QueryRow(ctx, `SELECT attempt, errors::text FROM cleat_job WHERE id = $1`, first.ID).Scan(&attempt, &errorsText); err != nil {
		t.Fatal(err)
	}
	if attempt != 1 || !containsText(errorsText, uniqueRetryConflictText) {
		t.Fatalf("attempt %d errors %s calls %v", attempt, errorsText, calls)
	}
}

func containsText(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && (s == sub || len(s) > len(sub) && (s[:len(sub)] == sub || containsText(s[1:], sub))))
}

// Many clients racing to insert the same unique job get one row, and every
// loser is told the winner's id.
func TestUniqueInsertRace(t *testing.T) {
	reset(t)
	ctx := context.Background()
	cfg := Config{InsertOnly: true, UniquenessKey: []byte("race-uniqueness-key")}
	clients := []*Client{newDev(t, cfg), newDev(t, cfg), newDev(t, cfg)}
	const racers = 30
	results := make(chan *InsertResult, racers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range racers {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			<-start
			res, err := c.Insert(ctx, "once", []byte(`{"order":42}`), &InsertOpts{Unique: &UniqueOpts{ByArgs: true}})
			if err != nil {
				t.Errorf("insert: %v", err)
				return
			}
			results <- res
		}(clients[i%len(clients)])
	}
	close(start)
	wg.Wait()
	close(results)
	ids := map[int64]int{}
	fresh := 0
	for res := range results {
		ids[res.ID]++
		if !res.Duplicate {
			fresh++
		}
	}
	if len(ids) != 1 || fresh != 1 {
		t.Fatalf("got ids %v with %d fresh inserts, want one id and one fresh insert", ids, fresh)
	}
	if n := countJobs(t); n != 1 {
		t.Fatalf("%d rows", n)
	}
}

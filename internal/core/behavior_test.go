package core

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestInsertCommitRollbackAndStandalone(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})

	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.InsertTx(ctx, tx, "send", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	var visible int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE id = $1`, res.ID).Scan(&visible); err != nil {
		t.Fatal(err)
	}
	if visible != 0 {
		t.Fatal("job was visible before commit")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE id = $1`, res.ID).Scan(&visible); err != nil {
		t.Fatal(err)
	}
	if visible != 1 {
		t.Fatal("job was not visible after commit")
	}

	tx, err = testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.InsertTx(ctx, tx, "send", []byte(`{"n":2}`), nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if countJobs(t) != 1 {
		t.Fatalf("rollback left jobs: %d", countJobs(t))
	}

	standalone, err := client.Insert(ctx, "send", []byte(`{"n":3}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	state, _, _, _ := jobRow(t, standalone.ID)
	if state != StateAvailable {
		t.Fatalf("state %s", state)
	}
}

func TestInsertOnlyClientDoesNotWork(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("send", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		InsertOnly: true,
		Workers:    workers,
		Queues:     map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}},
		Periodic:   []Periodic{{Kind: "tick", Args: []byte(`{}`), Every: time.Millisecond}},
	})
	res, err := client.Insert(ctx, "send", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	state, _, _, _ := jobRow(t, res.ID)
	if state != StateAvailable {
		t.Fatalf("insert-only client worked the job: %s", state)
	}
	if countJobs(t) != 1 {
		t.Fatalf("periodic job was inserted: %d", countJobs(t))
	}
	var leaders int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_leader`).Scan(&leaders); err != nil {
		t.Fatal(err)
	}
	if leaders != 0 {
		t.Fatal("insert-only client elected a leader")
	}
}

func TestFetchOrderAndCompletion(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := workers.AddComplete("done", func(context.Context, *Job) error { return nil }, func(ctx context.Context, tx pgx.Tx, job *Job) error {
		_, err := tx.Exec(ctx, `SELECT 1`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers, Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 4}}})

	future, err := client.Insert(ctx, "work", []byte(`{}`), &InsertOpts{ScheduledAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	due, err := client.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 0 {
		t.Fatal("fetched a future job")
	}
	state, _, _, _ := jobRow(t, future.ID)
	if state != StateScheduled {
		t.Fatalf("future state %s", state)
	}

	low, err := client.Insert(ctx, "work", []byte(`{"p":4}`), &InsertOpts{Priority: 4})
	if err != nil {
		t.Fatal(err)
	}
	high, err := client.Insert(ctx, "work", []byte(`{"p":1}`), &InsertOpts{Priority: 1})
	if err != nil {
		t.Fatal(err)
	}
	mid, err := client.Insert(ctx, "work", []byte(`{"p":2}`), &InsertOpts{Priority: 2})
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].ID != high.ID || got[1].ID != mid.ID || got[2].ID != low.ID {
		t.Fatalf("order = %#v", ids(got))
	}
	// Release the running rows so the completion test can work a fresh job.
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET state = 'completed', finalized_at = now() WHERE id = ANY($1)`, []int64{high.ID, mid.ID, low.ID}); err != nil {
		t.Fatal(err)
	}

	job, err := client.Insert(ctx, "done", []byte(`{"ok":true}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, finalized, _ := jobRow(t, job.ID)
		return state == StateCompleted && finalized != nil
	})
}

func TestRetryDiscardSnoozeCancelAndShutdown(t *testing.T) {
	reset(t)
	ctx := context.Background()

	t.Run("retry", func(t *testing.T) {
		reset(t)
		workers := NewWorkers()
		if err := workers.Add("retry", func(context.Context, *Job) error { return errors.New("temporary") }); err != nil {
			t.Fatal(err)
		}
		client := newDev(t, Config{
			Workers: workers,
			Queues:  map[string]QueueConfig{DefaultQueue: {MaxWorkers: 1}},
			Rand:    constReader(0),
		})
		res, err := client.Insert(ctx, "retry", []byte(`{}`), &InsertOpts{MaxAttempts: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, func() bool {
			state, _, _, _ := jobRow(t, res.ID)
			return state == StateRetryable
		})
		var attempted time.Time
		var scheduled time.Time
		var errorsText string
		if err := testPool.QueryRow(ctx, `SELECT attempted_at, scheduled_at, errors::text FROM cleat_job WHERE id = $1`, res.ID).Scan(&attempted, &scheduled, &errorsText); err != nil {
			t.Fatal(err)
		}
		delta := scheduled.Sub(attempted)
		if delta < 890*time.Millisecond || delta > 1100*time.Millisecond {
			t.Fatalf("retry delay %s outside ±10%% of 1s", delta)
		}
		if !strings.Contains(errorsText, "temporary") {
			t.Fatalf("errors %s", errorsText)
		}
	})

	t.Run("discard", func(t *testing.T) {
		reset(t)
		workers := NewWorkers()
		if err := workers.Add("once", func(context.Context, *Job) error { return errors.New("nope") }); err != nil {
			t.Fatal(err)
		}
		client := newDev(t, Config{Workers: workers})
		res, err := client.Insert(ctx, "once", []byte(`{}`), &InsertOpts{MaxAttempts: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, func() bool {
			state, _, finalized, _ := jobRow(t, res.ID)
			return state == StateDiscarded && finalized != nil
		})
	})

	t.Run("snooze", func(t *testing.T) {
		reset(t)
		workers := NewWorkers()
		if err := workers.Add("later", func(context.Context, *Job) error { return Snooze(time.Hour) }); err != nil {
			t.Fatal(err)
		}
		client := newDev(t, Config{Workers: workers})
		res, err := client.Insert(ctx, "later", []byte(`{}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, func() bool {
			state, attempt, _, scheduled := jobRow(t, res.ID)
			return state == StateScheduled && attempt == 0 && scheduled.After(time.Now().Add(50*time.Minute))
		})
	})

	t.Run("cancel", func(t *testing.T) {
		reset(t)
		workers := NewWorkers()
		if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
			t.Fatal(err)
		}
		client := newDev(t, Config{Workers: workers})
		res, err := client.Insert(ctx, "work", []byte(`{}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Cancel(ctx, res.ID); err != nil {
			t.Fatal(err)
		}
		state, _, finalized, _ := jobRow(t, res.ID)
		if state != StateCancelled || finalized == nil {
			t.Fatalf("state %s finalized %v", state, finalized)
		}
		got, err := client.lockJobs(ctx, DefaultQueue, 5)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatal("cancelled job was fetched")
		}
	})

	t.Run("shutdown", func(t *testing.T) {
		reset(t)
		workers := NewWorkers()
		if err := workers.Add("block", func(ctx context.Context, _ *Job) error {
			<-ctx.Done()
			return ctx.Err()
		}); err != nil {
			t.Fatal(err)
		}
		client := newDev(t, Config{
			Workers:         workers,
			SoftStopTimeout: 80 * time.Millisecond,
		})
		res, err := client.Insert(ctx, "block", []byte(`{}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, func() bool {
			state, _, _, _ := jobRow(t, res.ID)
			return state == StateRunning
		})
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := client.Stop(stopCtx); err != nil {
			t.Fatal(err)
		}
		state, attempt, finalized, _ := jobRow(t, res.ID)
		if state != StateAvailable || attempt != 0 || finalized != nil {
			t.Fatalf("state %s attempt %d finalized %v", state, attempt, finalized)
		}
	})
}

func TestQueuesPauseAndCap(t *testing.T) {
	reset(t)
	ctx := context.Background()
	started := make(chan int64, 1)
	release := make(chan struct{})
	workers := NewWorkers()
	if err := workers.Add("work", func(ctx context.Context, job *Job) error {
		select {
		case started <- job.ID:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{DefaultQueue: {MaxWorkers: 1}},
	})
	first, err := client.Insert(ctx, "work", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "work", []byte(`{"n":2}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.Insert(ctx, "work", []byte(`{"n":3}`), &InsertOpts{Queue: "bulk"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-started:
		if id != first.ID {
			t.Fatalf("started %d", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first job did not start")
	}
	time.Sleep(60 * time.Millisecond)
	state, _, _, _ := jobRow(t, second.ID)
	if state != StateAvailable {
		t.Fatalf("second job state %s", state)
	}
	state, _, _, _ = jobRow(t, other.ID)
	if state != StateAvailable {
		t.Fatalf("other queue state %s", state)
	}
	var heartbeats int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_queue WHERE name = 'default' AND updated_at IS NOT NULL`).Scan(&heartbeats); err != nil {
		t.Fatal(err)
	}
	if heartbeats != 1 {
		t.Fatal("queue was not heartbeated")
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateCompleted
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	if err := client.Stop(stopCtx); err != nil {
		stopCancel()
		t.Fatal(err)
	}
	stopCancel()

	reset(t)
	workers = NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	paused := newDev(t, Config{Workers: workers})
	job, err := paused.Insert(ctx, "work", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := paused.Pause(ctx, "*"); err != nil {
		t.Fatal(err)
	}
	if err := paused.Start(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	state, _, _, _ = jobRow(t, job.ID)
	if state != StateAvailable {
		t.Fatalf("paused queue ran the job: %s", state)
	}
	if err := paused.Resume(ctx, DefaultQueue); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, job.ID)
		return state == StateCompleted
	})
}

func TestStartAgainAfterStop(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var calls atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("once", func(context.Context, *Job) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := client.Insert(ctx, "once", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, first.ID)
		return state == StateCompleted
	})
	if calls.Load() != 1 {
		t.Fatalf("calls after first start %d", calls.Load())
	}
	if err := client.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "once", []byte(`{"n":2}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, second.ID)
		return state == StateCompleted
	})
	if calls.Load() != 2 {
		t.Fatalf("calls after restart %d", calls.Load())
	}
}

func TestSettleRetriesTransientFailure(t *testing.T) {
	var n atomic.Int32
	settle(func(context.Context) error {
		if n.Add(1) < 3 {
			return errors.New("down")
		}
		return nil
	})
	if n.Load() != 3 {
		t.Fatalf("calls %d", n.Load())
	}
}

func ids(jobs []storedJob) []int64 {
	out := make([]int64, len(jobs))
	for i, job := range jobs {
		out[i] = job.ID
	}
	return out
}

// A backlog must not drain at one batch per poll tick. A finished job lets the
// producer fetch again right away.
func TestBacklogDrainsFasterThanThePoll(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var done atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("quick", func(context.Context, *Job) error {
		done.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// With a one-second poll and 4 workers, one batch per tick would take
	// about 250 seconds for 1000 jobs.
	client := newDev(t, Config{Workers: workers, PollInterval: time.Second, Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 4}}})
	if _, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args)
		SELECT 'available', 1, 'quick', 'default', now(), '{}' FROM generate_series(1, 1000)`); err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool { return done.Load() == 1000 })
}

// After Pause returns, no new job starts on that queue until Resume, even
// with a backlog and several clients.
func TestPauseHoldsUnderLoad(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var started atomic.Int64
	var paused atomic.Bool
	var leaked atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("tick", func(context.Context, *Job) error {
		if paused.Load() {
			leaked.Add(1)
		}
		started.Add(1)
		time.Sleep(2 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Workers: workers, Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 4}}}
	a, b := newDev(t, cfg), newDev(t, cfg)
	if _, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args)
		SELECT 'available', 1, 'tick', 'default', now(), '{}' FROM generate_series(1, 3000)`); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Client{a, b} {
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 10*time.Second, func() bool { return started.Load() > 200 })
	if err := a.Pause(ctx, DefaultQueue); err != nil {
		t.Fatal(err)
	}
	// Claims already in flight when Pause committed may still start.
	time.Sleep(100 * time.Millisecond)
	paused.Store(true)
	time.Sleep(500 * time.Millisecond)
	if n := leaked.Load(); n != 0 {
		t.Fatalf("%d jobs started while paused", n)
	}
	paused.Store(false)
	if err := b.Resume(ctx, DefaultQueue); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool { return started.Load() == 3000 })
}

// Hooks fire once per stored outcome: one Error per failed attempt, one
// Complete per committed completion, and none for a failing complete callback's
// lost completion.
func TestHooksFireOncePerOutcome(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var mu sync.Mutex
	errorsSeen := map[int64]int{}
	completes := map[int64]int{}
	hooks := &Hooks{
		Error: func(_ context.Context, job *Job, _ error) {
			mu.Lock()
			errorsSeen[job.ID]++
			mu.Unlock()
		},
		Complete: func(_ context.Context, job *Job) {
			mu.Lock()
			completes[job.ID]++
			mu.Unlock()
		},
	}
	workers := NewWorkers()
	if err := workers.Add("twice", func(_ context.Context, job *Job) error {
		if job.Attempt <= 2 {
			return errors.New("not yet")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := workers.AddComplete("badcallback", func(context.Context, *Job) error { return nil },
		func(context.Context, pgx.Tx, *Job) error { return errors.New("callback fails") }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers, Hooks: hooks, RetryDelay: func(int, error) time.Duration { return 10 * time.Millisecond }})
	twice := mustInsert(t, ctx, client, "twice", []byte(`{}`), nil)
	bad := mustInsert(t, ctx, client, "badcallback", []byte(`{}`), &InsertOpts{MaxAttempts: 1})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitJobState(t, twice.ID, StateCompleted)
	waitJobState(t, bad.ID, StateDiscarded)
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if errorsSeen[twice.ID] != 2 || completes[twice.ID] != 1 {
		t.Errorf("twice: %d errors, %d completes; want 2 and 1", errorsSeen[twice.ID], completes[twice.ID])
	}
	if errorsSeen[bad.ID] != 1 || completes[bad.ID] != 0 {
		t.Errorf("bad callback: %d errors, %d completes; want 1 and 0", errorsSeen[bad.ID], completes[bad.ID])
	}
}

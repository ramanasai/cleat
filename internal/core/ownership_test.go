package core

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
)

// A worker whose attempt was rescued and claimed again must not complete,
// fail, checkpoint, or run its complete callback on the newer attempt.
func TestStaleAttemptCannotWriteTheJob(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	inserted, err := client.Insert(ctx, "work", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	old, err := client.lockJobs(ctx, DefaultQueue, 1)
	if err != nil || len(old) != 1 {
		t.Fatalf("first claim %v %d", err, len(old))
	}
	// What the leader's rescue does to a handler that ran too long.
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'retryable', scheduled_at = now() - interval '1 second'
		WHERE id = $1`, inserted.ID); err != nil {
		t.Fatal(err)
	}
	current, err := client.lockJobs(ctx, DefaultQueue, 1)
	if err != nil || len(current) != 1 || current[0].Attempt != old[0].Attempt+1 {
		t.Fatalf("second claim %v %+v", err, current)
	}

	var calls atomic.Int32
	callback := func(ctx context.Context, tx pgx.Tx, job *Job) error {
		calls.Add(1)
		return nil
	}
	if err := client.completeJob(ctx, old[0], callback); err != nil {
		t.Fatal(err)
	}
	if err := client.failJob(ctx, old[0], errors.New("late")); err != nil {
		t.Fatal(err)
	}
	var errCount int
	if err := testPool.QueryRow(ctx, `SELECT jsonb_array_length(errors) FROM cleat_job WHERE id = $1`, inserted.ID).Scan(&errCount); err != nil {
		t.Fatal(err)
	}
	state, attempt, _, _ := jobRow(t, inserted.ID)
	if state != StateRunning || attempt != current[0].Attempt || calls.Load() != 0 || errCount != 0 {
		t.Fatalf("stale attempt wrote the job: state %s attempt %d callbacks %d errors %d", state, attempt, calls.Load(), errCount)
	}

	if err := client.completeJob(ctx, current[0], callback); err != nil {
		t.Fatal(err)
	}
	state, _, _, _ = jobRow(t, inserted.ID)
	if state != StateCompleted || calls.Load() != 1 {
		t.Fatalf("current attempt: state %s callbacks %d", state, calls.Load())
	}
}

// A failing complete callback records one failed attempt and does not commit
// the completion or run the callback again.
func TestFailingCallbackRecordsOneFailure(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	inserted, err := client.Insert(ctx, "work", []byte(`{}`), &InsertOpts{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := client.lockJobs(ctx, DefaultQueue, 1)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claim %v %d", err, len(jobs))
	}
	var calls atomic.Int32
	callback := func(ctx context.Context, tx pgx.Tx, job *Job) error {
		calls.Add(1)
		return errors.New("callback broke")
	}
	// One call must settle it: no error that would make settle retry.
	if err := client.completeJob(ctx, jobs[0], callback); err != nil {
		t.Fatalf("completeJob: %v", err)
	}
	state, _, finalized, _ := jobRow(t, inserted.ID)
	if state != StateRetryable || finalized != nil || calls.Load() != 1 {
		t.Fatalf("state %s finalized %v callbacks %d", state, finalized, calls.Load())
	}
}

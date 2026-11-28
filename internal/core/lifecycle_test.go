package core

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"
)

func TestEphemeralDeadLetterCheckpointAndRetention(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := retentionClient(t)
	ephemeral := mustInsert(t, ctx, client, "gone", []byte(`{}`), &InsertOpts{Ephemeral: true})
	doomed := mustInsert(t, ctx, client, "fail", []byte(`{"bad":true}`), &InsertOpts{MaxAttempts: 1})
	resume := mustInsert(t, ctx, client, "resume", []byte(`{}`), nil)
	fast := mustInsert(t, ctx, client, "gone", []byte(`{}`), &InsertOpts{Queue: "fast"})
	slow := mustInsert(t, ctx, client, "gone", []byte(`{}`), &InsertOpts{Queue: "slow"})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitRowGone(t, ephemeral.ID)
	waitJobState(t, doomed.ID, StateDiscarded)
	assertOneDeadLetter(t, ctx, doomed.ID)
	waitAttempt(t, resume.ID, StateRetryable, 1)
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET scheduled_at = now() - interval '1 second' WHERE id = $1`, resume.ID); err != nil {
		t.Fatal(err)
	}
	waitJobState(t, resume.ID, StateCompleted)
	waitFastGoneSlowKept(t, fast.ID, slow.ID)
}

func retentionClient(t *testing.T) *Client {
	t.Helper()
	workers := NewWorkers()
	if err := workers.Add("gone", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("fail", func(context.Context, *Job) error { return errors.New("nope") }); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("resume", resumeFromCheckpoint); err != nil {
		t.Fatal(err)
	}
	return newDev(t, Config{
		Workers:         workers,
		DeadLetterQueue: "failed",
		Queues: map[string]QueueConfig{
			DefaultQueue: {MaxWorkers: 4},
			"fast":       {MaxWorkers: 2, CompletedRetention: time.Millisecond},
			"slow":       {MaxWorkers: 2, CompletedRetention: 24 * time.Hour},
		},
	})
}

func resumeFromCheckpoint(ctx context.Context, job *Job) error {
	if len(job.Checkpoint) == 0 {
		if err := SaveCheckpoint(ctx, []byte(`{"step":1}`)); err != nil {
			return err
		}
		return errors.New("pause")
	}
	if !bytes.Contains(job.Checkpoint, []byte(`"step":1`)) {
		return errors.New("checkpoint missing")
	}
	return nil
}

func mustInsert(t *testing.T, ctx context.Context, client *Client, kind string, args []byte, opts *InsertOpts) *InsertResult {
	t.Helper()
	res, err := client.Insert(ctx, kind, args, opts)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func waitRowGone(t *testing.T, id int64) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		return rowCount(id) == 0
	})
}

func rowCount(id int64) int {
	var n int
	err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM cleat_job WHERE id = $1`, id).Scan(&n)
	if err != nil {
		return -1
	}
	return n
}

func waitJobState(t *testing.T, id int64, want string) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, id)
		return state == want
	})
}

func assertOneDeadLetter(t *testing.T, ctx context.Context, id int64) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		var letters int
		err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE queue = 'failed' AND dead_letter_of = $1`, id).Scan(&letters)
		return err == nil && letters == 1
	})
}

func waitAttempt(t *testing.T, id int64, want string, attempt int) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		state, got, _, _ := jobRow(t, id)
		return state == want && got == attempt
	})
}

func waitFastGoneSlowKept(t *testing.T, fast, slow int64) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		if rowCount(fast) != 0 {
			return false
		}
		state, _, _, _ := jobRow(t, slow)
		return state == StateCompleted
	})
}

// An ephemeral job is deleted when it completes. Wait reports that as completed.
func TestWaitReportsEphemeralCompletion(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("gone", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	job := mustInsert(t, ctx, client, "gone", []byte(`{}`), &InsertOpts{Ephemeral: true, ScheduledAt: time.Now().Add(300 * time.Millisecond)})
	type result struct {
		state string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		state, err := client.Wait(ctx, job.ID)
		done <- result{state, err}
	}()
	time.Sleep(50 * time.Millisecond)
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil || got.state != StateCompleted {
			t.Fatalf("Wait = %q, %v", got.state, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return")
	}
}

// A checkpoint saved on one attempt is visible on the next, and a later save replaces it.
func TestCheckpointCarriesAcrossAttempts(t *testing.T) {
	reset(t)
	ctx := context.Background()
	seen := make(chan string, 4)
	workers := NewWorkers()
	if err := workers.Add("resume", func(ctx context.Context, job *Job) error {
		seen <- string(job.Checkpoint)
		switch job.Attempt {
		case 1:
			if err := SaveCheckpoint(ctx, []byte(`{"step":1}`)); err != nil {
				return err
			}
			return errors.New("crash after step 1")
		case 2:
			if err := SaveCheckpoint(ctx, []byte(`{"step":2}`)); err != nil {
				return err
			}
			return errors.New("crash after step 2")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers, RetryDelay: func(int, error) time.Duration { return 10 * time.Millisecond }})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	job := mustInsert(t, ctx, client, "resume", []byte(`{}`), nil)
	var got []string
	for range 3 {
		select {
		case cp := <-seen:
			got = append(got, cp)
		case <-time.After(5 * time.Second):
			t.Fatalf("attempts seen %v", got)
		}
	}
	if got[0] != "" || got[1] != `{"step": 1}` && got[1] != `{"step":1}` || got[2] != `{"step": 2}` && got[2] != `{"step":2}` {
		t.Fatalf("checkpoints by attempt %q", got)
	}
	waitJobState(t, job.ID, StateCompleted)
}

// Stopping a client while it claims must not lose the jobs that claim
// committed. A lost claim leaves a row running with no worker; rescue then
// records it as abandoned and, with one attempt allowed, discards it.
func TestStopDuringClaimLosesNoJobs(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("quick", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Workers: workers, PollInterval: 2 * time.Millisecond, RescueAfter: 300 * time.Millisecond,
		Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 8}}}
	churned := newDev(t, cfg)
	steady := newDev(t, cfg)
	if err := steady.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args)
		SELECT 'available', 1, 'quick', 'default', now(), '{}' FROM generate_series(1, 20000)`); err != nil {
		t.Fatal(err)
	}
	churnStart := time.Now()
	for range 150 {
		if err := churned.Start(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(1+rand.IntN(5)) * time.Millisecond)
		stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := churned.Stop(stopCtx); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	t.Logf("churn took %v", time.Since(churnStart).Round(time.Millisecond))
	drainStart := time.Now()
	defer func() { t.Logf("drain took %v", time.Since(drainStart).Round(time.Millisecond)) }()
	waitFor(t, 60*time.Second, func() bool {
		var open int
		_ = testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE state NOT IN ('completed', 'cancelled', 'discarded')`).Scan(&open)
		return open == 0
	})
	var lost int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE state = 'discarded'`).Scan(&lost); err != nil {
		t.Fatal(err)
	}
	if lost != 0 {
		t.Fatalf("%d jobs were claimed, lost during Stop, and discarded as abandoned", lost)
	}
}

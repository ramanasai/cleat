package core

import (
	"bytes"
	"context"
	"errors"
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

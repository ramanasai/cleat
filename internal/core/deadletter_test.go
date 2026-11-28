package core

import (
	"context"
	"fmt"
	"testing"
)

// When the dead-letter copy cannot be written, the discard must not commit
// either, so the job is not left discarded with no copy.
func TestDiscardAndDeadLetterCommitTogether(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{DeadLetterQueue: "dead"})
	if _, err := testPool.Exec(ctx, `
		CREATE FUNCTION cleat_test_block_copy() RETURNS trigger LANGUAGE plpgsql AS
		'BEGIN RAISE EXCEPTION ''copy blocked''; END'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = testPool.Exec(context.Background(), `DROP FUNCTION IF EXISTS cleat_test_block_copy() CASCADE`)
	})
	if _, err := testPool.Exec(ctx, `
		CREATE TRIGGER cleat_test_block_copy BEFORE INSERT ON cleat_job
		FOR EACH ROW WHEN (NEW.dead_letter_of IS NOT NULL) EXECUTE FUNCTION cleat_test_block_copy()`); err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := testPool.QueryRow(ctx, `
		INSERT INTO cleat_job (state, attempt, max_attempts, kind, queue, scheduled_at, args)
		VALUES ('running', 1, 1, 'send', 'default', now(), '{}') RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	job := storedJob{}
	job.ID, job.Attempt, job.MaxAttempts = id, 1, 1
	if err := client.failJob(ctx, job, fmt.Errorf("boom")); err == nil {
		t.Fatal("failJob succeeded although the copy failed")
	}
	if state, _, _, _ := jobRow(t, id); state != StateRunning {
		t.Fatalf("discard committed without its copy: %s", state)
	}
}

package core

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTagsFetchFilter(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	workers.Add("send", func(context.Context, *Job) error { return nil })
	filtered := newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{"default": {MaxWorkers: 2, Tags: []string{"billing"}}},
	})
	match, err := filtered.Insert(ctx, "send", []byte(`{}`), &InsertOpts{Tags: []string{"billing", "eu"}})
	if err != nil {
		t.Fatal(err)
	}
	other, err := filtered.Insert(ctx, "send", []byte(`{}`), &InsertOpts{Tags: []string{"mail"}})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := filtered.Insert(ctx, "send", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := filtered.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != match.ID || len(got[0].Tags) != 2 || got[0].Tags[0] != "billing" {
		t.Fatalf("claimed %#v", got)
	}
	open := newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{"default": {MaxWorkers: 2}},
	})
	rest, err := open.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 2 || rest[0].ID != other.ID || rest[1].ID != plain.ID {
		t.Fatalf("unfiltered claim %#v", rest)
	}

	if _, err := filtered.Insert(ctx, "send", []byte(`{}`), &InsertOpts{Tags: []string{"a", "a"}}); err == nil || !strings.Contains(err.Error(), "duplicate tag") {
		t.Fatalf("duplicate tag: %v", err)
	}
	if _, err := New(testPool, Config{
		Profile: ProfileDev,
		Workers: workers,
		Queues:  map[string]QueueConfig{"default": {MaxWorkers: 1, Tags: []string{""}}},
	}); err == nil {
		t.Fatal("empty tag was accepted")
	}
}

func TestRetryDelayAndHooks(t *testing.T) {
	reset(t)
	ctx := context.Background()
	when := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	var inserts, failures, dones atomic.Int32
	workers := NewWorkers()
	workers.Add("work", func(context.Context, *Job) error {
		return errors.New("not yet")
	})
	client := newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{"default": {MaxWorkers: 1}},
		Now:     func() time.Time { return when },
		RetryDelay: func(attempt int, err error) time.Duration {
			if attempt != 1 || err == nil || err.Error() != "not yet" {
				t.Errorf("retry delay attempt=%d err=%v", attempt, err)
			}
			return 5 * time.Second
		},
		Hooks: &Hooks{
			Insert:   func(context.Context, *InsertResult) { inserts.Add(1) },
			Error:    func(context.Context, *Job, error) { failures.Add(1) },
			Complete: func(context.Context, *Job) { dones.Add(1) },
		},
	})
	res, err := client.Insert(ctx, "work", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if inserts.Load() != 1 {
		t.Fatalf("insert hooks = %d", inserts.Load())
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, attempt, _, scheduled := jobRow(t, res.ID)
		return state == StateRetryable && attempt == 1 && scheduled.Equal(when.Add(5*time.Second))
	})
	if failures.Load() != 1 || dones.Load() != 0 {
		t.Fatalf("hooks errors=%d completes=%d", failures.Load(), dones.Load())
	}
}

func TestHookPanicDoesNotFailTheJob(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	workers.Add("work", func(context.Context, *Job) error { return nil })
	client := newDev(t, Config{
		Workers: workers,
		Hooks: &Hooks{
			Complete: func(context.Context, *Job) { panic("hook") },
		},
	})
	res, err := client.Insert(ctx, "work", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, res.ID)
		return state == StateCompleted
	})
}

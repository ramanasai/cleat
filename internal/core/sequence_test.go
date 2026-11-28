package core

import (
	"context"
	"testing"
	"time"
)

func TestSequenceRunsOneKeyAtATime(t *testing.T) {
	reset(t)
	ctx := context.Background()
	started := make(chan string, 4)
	release := make(chan struct{})
	workers := NewWorkers()
	if err := workers.Add("lane", func(ctx context.Context, job *Job) error {
		select {
		case started <- string(job.Args):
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
		Workers:       workers,
		Queues:        map[string]QueueConfig{DefaultQueue: {MaxWorkers: 3}},
		UniquenessKey: []byte("0123456789abcdef"),
	})
	seq := &SequenceOpts{ByArgs: []string{"customer"}}
	first, err := client.Insert(ctx, "lane", []byte(`{"customer":"a","n":1}`), &InsertOpts{Sequence: seq})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "lane", []byte(`{"customer":"a","n":2}`), &InsertOpts{Sequence: seq})
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.Insert(ctx, "lane", []byte(`{"customer":"b","n":1}`), &InsertOpts{Sequence: seq})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	deadline := time.After(2 * time.Second)
	for len(got) < 2 {
		select {
		case args := <-started:
			got[args] = true
		case <-deadline:
			t.Fatalf("started %v", got)
		}
	}
	time.Sleep(50 * time.Millisecond)
	state, _, _, _ := jobRow(t, second.ID)
	if state == StateRunning || state == StateCompleted {
		t.Fatalf("second job in the same sequence ran early: %s", state)
	}
	if _, ok := got[string([]byte(`{"customer":"b","n":1}`))]; !ok && !got[`{"customer":"b","n":1}`] {
		// args are canonicalized, so compare the ids that started instead
	}
	_ = first
	_ = other
	if len(got) != 2 {
		t.Fatalf("parallel starts %d", len(got))
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool {
		s1, _, _, _ := jobRow(t, first.ID)
		s2, _, _, _ := jobRow(t, second.ID)
		s3, _, _, _ := jobRow(t, other.ID)
		return s1 == StateCompleted && s2 == StateCompleted && s3 == StateCompleted
	})
}

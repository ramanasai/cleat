package core

import (
	"context"
	"fmt"
	"testing"
)

// One busy partition must not hide the jobs of another partition behind it.
func TestFullPartitionDoesNotStarveOthers(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers, Queues: map[string]QueueConfig{
		DefaultQueue: {MaxWorkers: 5, Concurrency: &Concurrency{Global: 1, ByArgs: []string{"tenant"}}},
	}})
	for i := range 20 {
		if _, err := client.Insert(ctx, "work", fmt.Appendf(nil, `{"tenant":"a","n":%d}`, i), nil); err != nil {
			t.Fatal(err)
		}
	}
	other, err := client.Insert(ctx, "work", []byte(`{"tenant":"b"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.lockJobs(ctx, DefaultQueue, 1)
	if err != nil || len(first) != 1 || first[0].ID == other.ID {
		t.Fatalf("first claim %v %+v", err, first)
	}
	next, err := client.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(next) != 1 || next[0].ID != other.ID {
		t.Fatalf("tenant b was not claimed past tenant a's full partition: got %d jobs", len(next))
	}
}

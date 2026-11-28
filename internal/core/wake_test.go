package core

import (
	"context"
	"testing"
	"time"
)

func TestCommittedJobWakesAnotherClient(t *testing.T) {
	reset(t)
	done := make(chan struct{})
	workers := NewWorkers()
	if err := workers.Add("ping", func(context.Context, *Job) error {
		close(done)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	worker := newDev(t, Config{
		Workers:      workers,
		Queues:       map[string]QueueConfig{DefaultQueue: {MaxWorkers: 1}},
		PollInterval: time.Hour,
	})
	if err := worker.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !worker.listening.Load() || worker.kickCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("worker was not listening")
		}
		time.Sleep(5 * time.Millisecond)
	}
	inserter := newDev(t, Config{InsertOnly: true})
	if _, err := inserter.Insert(context.Background(), "ping", []byte(`{}`), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("available job waited for the poll")
	}
}

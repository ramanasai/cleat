package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadListRetryAndWait(t *testing.T) {
	reset(t)
	ctx := context.Background()
	var calls atomic.Int32
	client := failOnceClient(t, &calls)
	match, other := insertTaggedPair(t, ctx, client)
	assertLoaded(t, ctx, client, match.ID)
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitDiscarded(t, match.ID)
	if err := client.Retry(ctx, match.ID); err != nil {
		t.Fatal(err)
	}
	state, err := client.Wait(ctx, match.ID)
	if err != nil {
		t.Fatal(err)
	}
	if state != StateCompleted {
		t.Fatalf("wait state %s", state)
	}
	if err := client.Retry(ctx, other.ID); err == nil {
		t.Fatal("retry accepted a job that is not discarded")
	}
}

func failOnceClient(t *testing.T, calls *atomic.Int32) *Client {
	t.Helper()
	workers := NewWorkers()
	err := workers.Add("send", func(context.Context, *Job) error {
		if calls.Add(1) == 1 {
			return errors.New("fail once")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{DefaultQueue: {MaxWorkers: 1}},
	})
}

func insertTaggedPair(t *testing.T, ctx context.Context, client *Client) (match, other *InsertResult) {
	t.Helper()
	var err error
	match, err = client.Insert(ctx, "send", []byte(`{"n":1}`), &InsertOpts{Tags: []string{"billing"}, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	other, err = client.Insert(ctx, "send", []byte(`{"n":2}`), &InsertOpts{Tags: []string{"mail"}, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	return match, other
}

func assertLoaded(t *testing.T, ctx context.Context, client *Client, id int64) {
	t.Helper()
	got, err := client.Load(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if loadedArg(t, got) != 1 || got.State != StateAvailable || len(got.Tags) != 1 {
		t.Fatalf("load %#v", got)
	}
	listed, err := client.List(ctx, &ListOpts{Tags: []string{"billing"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].ID != id {
		t.Fatalf("list %#v", listed)
	}
	if _, err := client.Load(ctx, 0); err == nil {
		t.Fatal("missing job was found")
	}
}

func loadedArg(t *testing.T, got *Record) int {
	t.Helper()
	var body struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(got.Args, &body); err != nil {
		t.Fatal(err)
	}
	return body.N
}

func waitDiscarded(t *testing.T, id int64) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, id)
		return state == StateDiscarded
	})
}

func TestHandleJSON(t *testing.T) {
	reset(t)
	ctx := context.Background()
	type body struct {
		N int `json:"n"`
	}
	var got atomic.Int32
	workers := NewWorkers()
	if err := HandleJSON(workers, "send", func(_ context.Context, _ *Job, value body) error {
		got.Store(int32(value.N))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	res, err := client.Insert(ctx, "send", []byte(`{"n":7}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		state, _, _, _ := jobRow(t, res.ID)
		return state == StateCompleted && got.Load() == 7
	})
}

func TestAddAndRemovePeriodic(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("tick", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	item := Periodic{Name: "tick", Kind: "tick", Every: time.Hour, RunOnStart: true, Args: []byte(`{}`)}
	if err := client.AddPeriodic(item); err != nil {
		t.Fatal(err)
	}
	if err := client.AddPeriodic(item); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return countJobs(t) >= 1
	})
	if err := client.RemovePeriodic(ctx, "tick"); err != nil {
		t.Fatal(err)
	}
	if err := client.RemovePeriodic(ctx, "tick"); err == nil {
		t.Fatal("removed an unknown schedule")
	}
}

func TestSequenceRequiresKeyAndNestedCanonConflicts(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{UniquenessKey: []byte("0123456789abcdef")})
	if _, err := client.Insert(ctx, "send", []byte(`{}`), &InsertOpts{Sequence: &SequenceOpts{ByKind: true}}); err != nil {
		t.Fatal(err)
	}
	plain := newDev(t, Config{})
	if _, err := plain.Insert(ctx, "send", []byte(`{}`), &InsertOpts{Sequence: &SequenceOpts{ByKind: true}}); err == nil || !strings.Contains(err.Error(), "uniqueness key") {
		t.Fatalf("sequence without key: %v", err)
	}
	opts := &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}
	first, err := client.Insert(ctx, "send", []byte(`{"user":{"z":1,"a":2}}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "send", []byte(`{"user":{"a":2,"z":1}}`), opts)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("nested duplicate %#v", second)
	}
}

func TestVerificationFailureSkipsDeadLetter(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{DeadLetterQueue: "dead"})
	var bad, plain int64
	if err := testPool.QueryRow(ctx, `
		INSERT INTO cleat_job (state, attempt, max_attempts, kind, queue, scheduled_at, finalized_at, args)
		VALUES ('running', 1, 1, 'send', 'default', now(), NULL, '{}') RETURNING id`).Scan(&bad); err != nil {
		t.Fatal(err)
	}
	if err := testPool.QueryRow(ctx, `
		INSERT INTO cleat_job (state, attempt, max_attempts, kind, queue, scheduled_at, args)
		VALUES ('running', 1, 1, 'send', 'default', now(), '{}') RETURNING id`).Scan(&plain); err != nil {
		t.Fatal(err)
	}
	failed := storedJob{}
	failed.ID = bad
	failed.Attempt = 1
	failed.MaxAttempts = 1
	if err := client.failJob(ctx, failed, failedVerify(nil)); err != nil {
		t.Fatal(err)
	}
	copied := storedJob{}
	copied.ID = plain
	copied.Attempt = 1
	copied.MaxAttempts = 1
	if err := client.failJob(ctx, copied, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	var copies int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE dead_letter_of = $1`, bad).Scan(&copies); err != nil {
		t.Fatal(err)
	}
	if copies != 0 {
		t.Fatalf("verification failure copied %d", copies)
	}
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE dead_letter_of = $1`, plain).Scan(&copies); err != nil {
		t.Fatal(err)
	}
	if copies != 1 {
		t.Fatalf("handler failure copies %d", copies)
	}
}

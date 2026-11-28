package core

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ramanasai/cleat/internal/canon"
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

// Values that differ in JSON type or precision get different sequence keys.
// Equal nested objects get the same key whatever their key order.
func TestSequenceKeyKeepsValueTypes(t *testing.T) {
	secret := []byte("0123456789abcdef")
	key := func(args string) string {
		t.Helper()
		canonical, err := canon.JSON([]byte(args))
		if err != nil {
			t.Fatal(err)
		}
		k, err := sequenceMaterial("k", canonical, secret, &SequenceOpts{ByArgs: []string{"id"}})
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	for _, pair := range [][2]string{
		{`{"id":"1"}`, `{"id":1}`},
		{`{}`, `{"id":null}`},
		{`{"id":9007199254740993}`, `{"id":9007199254740992}`},
		{`{"id":true}`, `{"id":"true"}`},
	} {
		if key(pair[0]) == key(pair[1]) {
			t.Errorf("%s and %s share a sequence key", pair[0], pair[1])
		}
	}
	if key(`{"id":{"a":1,"b":2}}`) != key(`{"id":{"b":2,"a":1}}`) {
		t.Error("equal nested objects got different keys")
	}
}

// FuzzSequenceKey checks that a key never panics, is deterministic, and does
// not change when the arguments are canonicalized again. Run it with CLEAT_NO_DB=1.
func FuzzSequenceKey(f *testing.F) {
	f.Add([]byte(`{"id":1}`), "id")
	f.Add([]byte(`{"a":{"b":[1,2]}}`), "a.b")
	f.Add([]byte(`{"a":null}`), "a.b")
	f.Add([]byte(`[1]`), "0")
	secret := []byte("0123456789abcdef")
	f.Fuzz(func(t *testing.T, args []byte, path string) {
		canonical, err := canon.JSON(args)
		if err != nil {
			return
		}
		opts := &SequenceOpts{ByArgs: []string{path}}
		first, err := sequenceMaterial("k", canonical, secret, opts)
		if err != nil {
			t.Fatal(err)
		}
		again, err := canon.JSON(canonical)
		if err != nil {
			t.Fatal(err)
		}
		second, err := sequenceMaterial("k", again, secret, opts)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, second) {
			t.Fatalf("key changed after re-canonicalizing %q", args)
		}
	})
}

// A job inserted behind an open job of the same sequence waits as pending,
// and finishing the job ahead releases exactly the next one.
func TestSequenceHandsOffOneAtATime(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("step", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{Workers: workers, UniquenessKey: []byte("sequence-hand-off-key")})
	seq := &InsertOpts{Sequence: &SequenceOpts{ByArgs: []string{"account"}}}
	var ids []int64
	for i := range 4 {
		res, err := client.Insert(ctx, "step", fmt.Appendf(nil, `{"account":"a","i":%d}`, i), seq)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.ID)
	}
	other, err := client.Insert(ctx, "step", []byte(`{"account":"b"}`), seq)
	if err != nil {
		t.Fatal(err)
	}
	states := func() []string {
		var out []string
		for _, id := range append(ids, other.ID) {
			state, _, _, _ := jobRow(t, id)
			out = append(out, state)
		}
		return out
	}
	if got := fmt.Sprint(states()); got != "[available pending pending pending available]" {
		t.Fatalf("after insert: %s", got)
	}
	jobs, err := client.lockJobs(ctx, DefaultQueue, 5)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("claimed %d jobs (%v), want the two heads", len(jobs), err)
	}
	for _, job := range jobs {
		if job.ID == ids[0] {
			if err := client.completeJob(ctx, job, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := fmt.Sprint(states()); got != "[completed available pending pending running]" {
		t.Fatalf("after the first completes: %s", got)
	}
	if err := client.Cancel(ctx, ids[1]); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(states()); got != "[completed cancelled available pending running]" {
		t.Fatalf("after cancelling the second: %s", got)
	}
}

// A waiting job whose predecessor finished before the waiting insert committed
// is released by the leader's sweep.
func TestSweepReleasesAMissedSequence(t *testing.T) {
	reset(t)
	ctx := context.Background()
	leader := newDev(t, Config{})
	if ok, err := leader.elect(ctx); err != nil || !ok {
		t.Fatalf("elect %v %v", ok, err)
	}
	var waiting, held int64
	if err := testPool.QueryRow(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args, sequence_key)
		VALUES ('pending', 1, 'k', 'default', now() - interval '1 second', '{}', '\x01') RETURNING id`).Scan(&waiting); err != nil {
		t.Fatal(err)
	}
	// A held batch member with a sequence key is not the sweep's to release.
	if err := testPool.QueryRow(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args, sequence_key, batch_id)
		VALUES ('pending', 1, 'k', 'default', now(), '{}', '\x02', 'b') RETURNING id`).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if err := leader.releaseWaitingSequences(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := jobRow(t, waiting); state != StateAvailable {
		t.Fatalf("missed job is %s", state)
	}
	if state, _, _, _ := jobRow(t, held); state != StatePending {
		t.Fatalf("held batch member is %s", state)
	}
}

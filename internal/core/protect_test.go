package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProductionProfileRequiresKeys(t *testing.T) {
	reset(t)
	if _, err := New(testPool, Config{}); err == nil {
		t.Fatal("production client started without keys")
	}
	kem, err := NewKEMKey768("kem")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(testPool, Config{KEMKeys: []*KEMKey{kem}, CurrentKEM: kem.ID}); err == nil {
		t.Fatal("production client started without a signer")
	}
	signer, err := NewSigner("sig")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(testPool, Config{Signer: signer}); err == nil {
		t.Fatal("production client started without a KEM key")
	}
}

func TestDevProfileStoresPlaintext(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{})
	res, err := client.Insert(ctx, "send", []byte(`{"hello":"plain"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	var argsNull, kemNull bool
	if err := testPool.QueryRow(ctx, `SELECT args IS NULL, kem_ciphertext IS NULL FROM cleat_job WHERE id = $1`, res.ID).Scan(&argsNull, &kemNull); err != nil {
		t.Fatal(err)
	}
	if argsNull || !kemNull {
		t.Fatalf("args null=%v kem null=%v", argsNull, kemNull)
	}
}

func TestProductionRoundTripTamperAndRotation(t *testing.T) {
	reset(t)
	ctx := context.Background()
	oldKey, err := NewKEMKey768("old")
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := NewKEMKey1024("new")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("sig")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("send", func(_ context.Context, job *Job) error {
		calls.Add(1)
		if !bytes.Contains(job.Args, []byte(`"user":"ada"`)) {
			t.Errorf("args %s", job.Args)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{
		Profile:      ProfileProduction,
		KEMKeys:      []*KEMKey{oldKey, newKey},
		CurrentKEM:   oldKey.ID,
		Signer:       signer,
		Workers:      workers,
		Queues:       map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}},
		PollInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(stopCtx)
	})

	payload := []byte(`{"user":"ada"}`)
	first, err := client.Insert(ctx, "send", payload, &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	var argsNull bool
	var param, keyID string
	if err := testPool.QueryRow(ctx, `SELECT args IS NULL, kem_param, kem_key_id FROM cleat_job WHERE id = $1`, first.ID).Scan(&argsNull, &param, &keyID); err != nil {
		t.Fatal(err)
	}
	if !argsNull || param != ParamMLKEM768 || keyID != "old" {
		t.Fatalf("null=%v param=%s key=%s", argsNull, param, keyID)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET args_ciphertext = args_ciphertext || '\x00' WHERE id = $1`, first.ID); err != nil {
		t.Fatal(err)
	}

	kept, err := client.Insert(ctx, "send", payload, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "send", payload, &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET signature = signature || '\x11' WHERE id = $1`, second.ID); err != nil {
		t.Fatal(err)
	}
	third, err := client.Insert(ctx, "send", payload, &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET kem_ciphertext = '\x00' WHERE id = $1`, third.ID); err != nil {
		t.Fatal(err)
	}
	if err := client.SetCurrentKEM(newKey.ID); err != nil {
		t.Fatal(err)
	}
	fourth, err := client.Insert(ctx, "send", payload, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		s1, _, _, _ := jobRow(t, first.ID)
		s2, _, _, _ := jobRow(t, second.ID)
		s3, _, _, _ := jobRow(t, third.ID)
		keptState, _, _, _ := jobRow(t, kept.ID)
		s4, _, _, _ := jobRow(t, fourth.ID)
		return s1 == StateDiscarded && s2 == StateDiscarded && s3 == StateDiscarded && keptState == StateCompleted && s4 == StateCompleted
	})
	if calls.Load() != 2 {
		t.Fatalf("worker calls %d", calls.Load())
	}
	var errorsText string
	var newParam, newID string
	if err := testPool.QueryRow(ctx, `SELECT kem_param, kem_key_id FROM cleat_job WHERE id = $1`, fourth.ID).Scan(&newParam, &newID); err != nil {
		t.Fatal(err)
	}
	if newParam != ParamMLKEM1024 || newID != "new" {
		t.Fatalf("rotated job param=%s key=%s", newParam, newID)
	}
	for _, id := range []int64{first.ID, second.ID, third.ID} {
		if err := testPool.QueryRow(ctx, `SELECT errors::text FROM cleat_job WHERE id = $1`, id).Scan(&errorsText); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(errorsText, verificationFailureText) {
			t.Fatalf("job %d errors %s", id, errorsText)
		}
	}
}

func TestLoadedKeysAndSignerRing(t *testing.T) {
	reset(t)
	ctx := context.Background()
	kem, err := NewKEMKey768("kem")
	if err != nil {
		t.Fatal(err)
	}
	oldSigner, err := NewSigner("old")
	if err != nil {
		t.Fatal(err)
	}
	newSigner, err := NewSigner("new")
	if err != nil {
		t.Fatal(err)
	}
	kemSeed, err := kem.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	oldSeed, err := oldSigner.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	newSeed, err := newSigner.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKEMKey("kem", "nope", kemSeed); err == nil {
		t.Fatal("unknown KEM parameter was accepted")
	}
	sealer, err := New(testPool, Config{
		Profile:       ProfileProduction,
		KEMKeys:       []*KEMKey{kem},
		CurrentKEM:    kem.ID,
		Signers:       []*Signer{oldSigner, newSigner},
		CurrentSigner: oldSigner.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"user":"ada"}`)
	first, err := sealer.Insert(ctx, "send", payload, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := sealer.SetCurrentSigner(newSigner.ID); err != nil {
		t.Fatal(err)
	}
	second, err := sealer.Insert(ctx, "send", payload, nil)
	if err != nil {
		t.Fatal(err)
	}

	loadedKEM, err := LoadKEMKey("kem", ParamMLKEM768, kemSeed)
	if err != nil {
		t.Fatal(err)
	}
	loadedOld, err := LoadSigner("old", oldSeed)
	if err != nil {
		t.Fatal(err)
	}
	loadedNew, err := LoadSigner("new", newSeed)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("send", func(_ context.Context, job *Job) error {
		calls.Add(1)
		if !bytes.Contains(job.Args, []byte(`"user":"ada"`)) {
			t.Errorf("args %s", job.Args)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	worker, err := New(testPool, Config{
		Profile:       ProfileProduction,
		KEMKeys:       []*KEMKey{loadedKEM},
		CurrentKEM:    loadedKEM.ID,
		Signers:       []*Signer{loadedOld, loadedNew},
		CurrentSigner: loadedNew.ID,
		Workers:       workers,
		Queues:        map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}},
		PollInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = worker.Stop(stopCtx)
	})
	if err := worker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		s1, _, _, _ := jobRow(t, first.ID)
		s2, _, _, _ := jobRow(t, second.ID)
		return s1 == StateCompleted && s2 == StateCompleted
	})
	if calls.Load() != 2 {
		t.Fatalf("worker calls %d", calls.Load())
	}
	if err := worker.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	if err := sealer.SetCurrentSigner(oldSigner.ID); err != nil {
		t.Fatal(err)
	}
	third, err := sealer.Insert(ctx, "send", payload, &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	narrowWorkers := NewWorkers()
	if err := narrowWorkers.Add("send", func(context.Context, *Job) error {
		t.Error("worker ran a job signed by a key it does not hold")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	narrow, err := New(testPool, Config{
		Profile:      ProfileProduction,
		KEMKeys:      []*KEMKey{loadedKEM},
		CurrentKEM:   loadedKEM.ID,
		Signer:       loadedNew,
		Workers:      narrowWorkers,
		Queues:       map[string]QueueConfig{DefaultQueue: {MaxWorkers: 1}},
		PollInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = narrow.Stop(stopCtx)
	})
	if err := narrow.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		state, _, _, _ := jobRow(t, third.ID)
		return state == StateDiscarded
	})
	var errorsText string
	if err := testPool.QueryRow(ctx, `SELECT errors::text FROM cleat_job WHERE id = $1`, third.ID).Scan(&errorsText); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(errorsText, verificationFailureText) {
		t.Fatalf("errors %s", errorsText)
	}
}

func TestEncryptedUniqueDigest(t *testing.T) {
	reset(t)
	ctx := context.Background()
	kem, err := NewKEMKey768("kem")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("sig")
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{
		Profile:       ProfileProduction,
		KEMKeys:       []*KEMKey{kem},
		CurrentKEM:    kem.ID,
		Signer:        signer,
		UniquenessKey: []byte("0123456789abcdef0123456789abcdef"),
		PollInterval:  time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("super-secret-value", 4)
	payload := []byte(`{"token":"` + secret + `"}`)
	opts := &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}
	first, err := client.Insert(ctx, "seal", payload, opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, "seal", payload, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("encrypted duplicate = %+v", second)
	}
	var digest []byte
	var argsNull bool
	if err := testPool.QueryRow(ctx, `SELECT args IS NULL, args_digest FROM cleat_job WHERE id = $1`, first.ID).Scan(&argsNull, &digest); err != nil {
		t.Fatal(err)
	}
	if !argsNull || len(digest) != 32 || bytes.Contains(digest, []byte(secret)) {
		t.Fatalf("args null=%v digest len=%d", argsNull, len(digest))
	}
}

// Two production clients share keys and rotate the KEM key and the signer
// halfway through. Every job opens with exactly its own arguments, once.
func TestProductionRotationUnderLoad(t *testing.T) {
	reset(t)
	ctx := context.Background()
	oldKey, err := NewKEMKey768("kem-old")
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := NewKEMKey1024("kem-new")
	if err != nil {
		t.Fatal(err)
	}
	oldSigner, err := NewSigner("sig-old")
	if err != nil {
		t.Fatal(err)
	}
	newSigner, err := NewSigner("sig-new")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	seen := map[int64]string{}
	var bad atomic.Int32
	workers := NewWorkers()
	if err := workers.Add("sealed", func(_ context.Context, job *Job) error {
		var args struct{ N int64 }
		if err := json.Unmarshal(job.Args, &args); err != nil {
			bad.Add(1)
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		if _, dup := seen[args.N]; dup {
			bad.Add(1)
		}
		seen[args.N] = string(job.Args)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	build := func() *Client {
		client, err := New(testPool, Config{
			Profile: ProfileProduction, KEMKeys: []*KEMKey{oldKey, newKey}, CurrentKEM: oldKey.ID,
			Signers: []*Signer{oldSigner, newSigner}, CurrentSigner: oldSigner.ID,
			Workers: workers, PollInterval: 15 * time.Millisecond,
			Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 6}},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Stop(c)
		})
		return client
	}
	a, b := build(), build()
	for _, c := range []*Client{a, b} {
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	const total = 400
	var wg sync.WaitGroup
	for i := range int64(total) {
		if i == total/2 {
			// Finish the first half on the old keys before rotating.
			wg.Wait()
			for _, c := range []*Client{a, b} {
				if err := c.SetCurrentKEM(newKey.ID); err != nil {
					t.Fatal(err)
				}
				if err := c.SetCurrentSigner(newSigner.ID); err != nil {
					t.Fatal(err)
				}
			}
		}
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			if _, err := c.Insert(ctx, "sealed", fmt.Appendf(nil, `{"n":%d,"pad":"%s"}`, i, strings.Repeat("x", int(i%64))), nil); err != nil {
				t.Errorf("insert %d: %v", i, err)
			}
		}([]*Client{a, b}[i%2])
	}
	wg.Wait()
	waitFor(t, 30*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == total
	})
	if bad.Load() != 0 {
		t.Fatalf("%d jobs opened with wrong or repeated arguments", bad.Load())
	}
	var plain, keys int
	if err := testPool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE args IS NOT NULL), count(DISTINCT kem_key_id) FROM cleat_job WHERE kind = 'sealed'`).Scan(&plain, &keys); err != nil {
		t.Fatal(err)
	}
	if plain != 0 || keys != 2 {
		t.Fatalf("plaintext rows %d, KEM keys used %d", plain, keys)
	}
}

// In production a discarded job's dead-letter copy is signed again under its own
// id. A worker on the dead-letter queue must verify it and see the original
// arguments.
func TestProductionDeadLetterCopyOpens(t *testing.T) {
	reset(t)
	ctx := context.Background()
	key, err := NewKEMKey768("k")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("s")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 2)
	workers := NewWorkers()
	if err := workers.Add("charge", func(_ context.Context, job *Job) error {
		if job.Queue == "dead" {
			got <- string(job.Args)
			return nil
		}
		return errors.New("card declined")
	}); err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{
		Profile: ProfileProduction, KEMKeys: []*KEMKey{key}, CurrentKEM: key.ID, Signer: signer,
		Workers: workers, PollInterval: 15 * time.Millisecond, DeadLetterQueue: "dead",
		Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 2}, "dead": {MaxWorkers: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(c)
	})
	original, err := client.Insert(ctx, "charge", []byte(`{"invoice":"inv_7","cents":1299}`), &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case args := <-got:
		if args != `{"cents":1299,"invoice":"inv_7"}` {
			t.Fatalf("copy opened with %s", args)
		}
	case <-time.After(5 * time.Second):
		var errs string
		_ = testPool.QueryRow(ctx, `SELECT coalesce(string_agg(errors::text, ' | '), '') FROM cleat_job WHERE dead_letter_of = $1`, original.ID).Scan(&errs)
		t.Fatalf("the dead-letter copy did not run; its errors: %s", errs)
	}
	var copies int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE dead_letter_of = $1 AND args IS NULL AND signature <> '\x00'`, original.ID).Scan(&copies); err != nil {
		t.Fatal(err)
	}
	if copies != 1 {
		t.Fatalf("%d sealed, signed copies", copies)
	}
}

// Workflow tasks are sealed in production. A child sees its own decrypted
// arguments and its parent's readable output.
func TestProductionWorkflowPassesOutput(t *testing.T) {
	reset(t)
	ctx := context.Background()
	key, err := NewKEMKey768("k")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("s")
	if err != nil {
		t.Fatal(err)
	}
	seen := make(chan [2]string, 1)
	workers := NewWorkers()
	if err := workers.Add("step", func(_ context.Context, job *Job) error {
		if job.TaskName == "parent" {
			job.Output = []byte(`{"total":42}`)
			return nil
		}
		seen <- [2]string{string(job.Args), string(job.Inputs["parent"])}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{
		Profile: ProfileProduction, KEMKeys: []*KEMKey{key}, CurrentKEM: key.ID, Signer: signer,
		Workers: workers, PollInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(c)
	})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.InsertWorkflow(ctx, []WorkflowTask{
		{Name: "parent", Kind: "step", Args: []byte(`{"secret":"p"}`)},
		{Name: "child", Kind: "step", Args: []byte(`{"secret":"c"}`), DependsOn: []string{"parent"}},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-seen:
		var output map[string]int
		if got[0] != `{"secret":"c"}` || json.Unmarshal([]byte(got[1]), &output) != nil || output["total"] != 42 {
			t.Fatalf("child args %s, parent input %s", got[0], got[1])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child did not run")
	}
	var plain int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE args IS NOT NULL`).Scan(&plain); err != nil {
		t.Fatal(err)
	}
	if plain != 0 {
		t.Fatalf("%d workflow rows stored plaintext arguments", plain)
	}
}

// Retry, snooze, rescue, and Retry() all move scheduled_at. A production job
// must still verify and run after each of them.
func TestProductionJobSurvivesReschedule(t *testing.T) {
	reset(t)
	ctx := context.Background()
	key, err := NewKEMKey768("k")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("s")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	runs := map[string][]int{}
	snoozed := map[int64]bool{}
	workers := NewWorkers()
	if err := workers.Add("flaky", func(_ context.Context, job *Job) error {
		mu.Lock()
		runs["flaky"] = append(runs["flaky"], job.Attempt)
		mu.Unlock()
		if job.Attempt == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("sleepy", func(_ context.Context, job *Job) error {
		mu.Lock()
		defer mu.Unlock()
		runs["sleepy"] = append(runs["sleepy"], job.Attempt)
		if !snoozed[job.ID] {
			snoozed[job.ID] = true
			return Snooze(20 * time.Millisecond)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The first attempt outlives RescueAfter, so the leader rescues it.
	if err := workers.Add("stuck", func(ctx context.Context, job *Job) error {
		if job.Attempt == 1 {
			select {
			case <-time.After(1500 * time.Millisecond):
			case <-ctx.Done():
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Fails once with one attempt allowed, then Retry runs it again.
	var retried atomic.Bool
	if err := workers.Add("once", func(context.Context, *Job) error {
		if !retried.Load() {
			return errors.New("needs a manual retry")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{
		Profile: ProfileProduction, KEMKeys: []*KEMKey{key}, CurrentKEM: key.ID, Signer: signer,
		Workers: workers, PollInterval: 15 * time.Millisecond, RescueAfter: 300 * time.Millisecond,
		RetryDelay: func(int, error) time.Duration { return 20 * time.Millisecond },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(c)
	})
	flaky, err := client.Insert(ctx, "flaky", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	sleepy, err := client.Insert(ctx, "sleepy", []byte(`{"n":2}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	stuck, err := client.Insert(ctx, "stuck", []byte(`{"n":3}`), &InsertOpts{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	once, err := client.Insert(ctx, "once", []byte(`{"n":4}`), &InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		state, _, _, _ := jobRow(t, once.ID)
		return state == StateDiscarded
	})
	retried.Store(true)
	if err := client.Retry(ctx, once.ID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{flaky.ID, sleepy.ID, stuck.ID, once.ID} {
		waitFor(t, 5*time.Second, func() bool {
			state, _, _, _ := jobRow(t, id)
			return state == StateCompleted || state == StateDiscarded
		})
		var state, errs string
		if err := testPool.QueryRow(ctx, `SELECT state::text, errors::text FROM cleat_job WHERE id = $1`, id).Scan(&state, &errs); err != nil {
			t.Fatal(err)
		}
		if state != StateCompleted {
			t.Errorf("job %d ended %s, errors %s", id, state, errs)
		}
	}
	// The stuck job must have been rescued and verified again on a later attempt.
	if _, attempt, _, _ := jobRow(t, stuck.ID); attempt < 2 {
		t.Errorf("stuck job finished on attempt %d, so rescue was not exercised", attempt)
	}
}

package core

import (
	"bytes"
	"context"
	"strings"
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

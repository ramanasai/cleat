package core

import (
	"bytes"
	"context"
	"testing"
	"time"
)

// The signed payload separates kind and queue with newlines. A row whose
// signature is valid, but whose kind or queue holds a newline, was shifted in
// the database and must not run.
func TestControlCharactersCannotShiftTheSignature(t *testing.T) {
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
	client, err := New(testPool, Config{Profile: ProfileProduction, KEMKeys: []*KEMKey{key}, CurrentKEM: key.ID, Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Insert(ctx, "a\nb", []byte(`{}`), nil); err == nil {
		t.Fatal("kind with a newline was accepted")
	}
	if _, err := client.Insert(ctx, "a", []byte(`{}`), &InsertOpts{Queue: "b\nc"}); err == nil {
		t.Fatal("queue with a newline was accepted")
	}

	// Signed as kind "a\nb", queue "c"; stored as kind "a", queue "b\nc".
	signedAs := signFields{id: 42, kind: "a\nb", queue: "c", priority: 1, maxAttempts: 1,
		scheduled: time.Now().UTC().Truncate(time.Microsecond)}
	env, err := sealArgs(key, []byte(`{"to":"ada"}`))
	if err != nil {
		t.Fatal(err)
	}
	signedAs.ciphertext = env.ciphertext
	shifted := signedAs
	shifted.kind, shifted.queue = "a", "b\nc"
	// Version 2 length-prefixes its fields, so the two splits differ.
	if bytes.Equal(signingPayload(signedAs), signingPayload(shifted)) {
		t.Fatal("version 2 signs both field splits the same")
	}
	// Version 1 joined fields with newlines, so a legacy row is still exposed.
	// The worker's control-character check is what rejects it.
	if !bytes.Equal(signingPayloadV1(signedAs), signingPayloadV1(shifted)) {
		t.Fatal("expected the two field splits to sign the same version 1 bytes")
	}
	sig, err := signer.sign(signingPayloadV1(signedAs))
	if err != nil {
		t.Fatal(err)
	}
	param, sigParam := env.param, ParamMLDSA65
	job := storedJob{ciphertext: env.ciphertext, nonce: env.nonce, kemParam: &param, kemKeyID: &env.keyID,
		kemCiphertext: env.kem, sigParam: &sigParam, sigKeyID: &signer.ID, signature: sig}
	job.ID, job.Kind, job.Queue = shifted.id, shifted.kind, shifted.queue
	job.Priority, job.MaxAttempts, job.ScheduledAt = shifted.priority, shifted.maxAttempts, shifted.scheduled
	if plain, err := client.materialize(job); err == nil {
		t.Fatalf("shifted row opened: %s", plain)
	}
}

// FuzzSigningFieldsAreUnambiguous checks that two different (kind, queue)
// pairs that both pass validation never sign the same bytes. Run it with
// CLEAT_NO_DB=1.
func FuzzSigningFieldsAreUnambiguous(f *testing.F) {
	f.Add("a\nb", "c", "a", "b\nc")
	f.Add("send", "default", "sen", "ddefault")
	f.Add("k", "q", "k", "q")
	f.Fuzz(func(t *testing.T, kind1, queue1, kind2, queue2 string) {
		if validKind(kind1) != nil || validKind(kind2) != nil {
			return
		}
		q1, err1 := validQueue(queue1)
		q2, err2 := validQueue(queue2)
		if err1 != nil || err2 != nil || (kind1 == kind2 && q1 == q2) {
			return
		}
		when := time.Unix(1700000000, 0).UTC()
		a := signingPayload(signFields{id: 7, kind: kind1, queue: q1, priority: 1, maxAttempts: 3, scheduled: when, ciphertext: []byte("ct")})
		b := signingPayload(signFields{id: 7, kind: kind2, queue: q2, priority: 1, maxAttempts: 3, scheduled: when, ciphertext: []byte("ct")})
		if bytes.Equal(a, b) {
			t.Fatalf("(%q,%q) and (%q,%q) sign the same bytes", kind1, q1, kind2, q2)
		}
	})
}

// A row signed with version 1 before the upgrade still opens while its
// schedule is unchanged, and fails once the schedule moved.
func TestVersion1SignatureStillVerifies(t *testing.T) {
	key, err := NewKEMKey768("k")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := NewSigner("s")
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(testPool, Config{Profile: ProfileProduction, KEMKeys: []*KEMKey{key}, CurrentKEM: key.ID, Signer: signer, InsertOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	env, err := sealArgs(key, []byte(`{"to":"ada"}`))
	if err != nil {
		t.Fatal(err)
	}
	when := time.Now().UTC().Truncate(time.Microsecond)
	fields := signFields{id: 9, kind: "send", queue: "default", priority: 1, maxAttempts: 3, scheduled: when, ciphertext: env.ciphertext}
	sig, err := signer.sign(signingPayloadV1(fields))
	if err != nil {
		t.Fatal(err)
	}
	param, sigParam := env.param, ParamMLDSA65
	job := storedJob{ciphertext: env.ciphertext, nonce: env.nonce, kemParam: &param, kemKeyID: &env.keyID,
		kemCiphertext: env.kem, sigParam: &sigParam, sigKeyID: &signer.ID, signature: sig}
	job.ID, job.Kind, job.Queue, job.Priority, job.MaxAttempts, job.ScheduledAt = 9, "send", "default", 1, 3, when
	plain, err := client.materialize(job)
	if err != nil || string(plain) != `{"to":"ada"}` {
		t.Fatalf("version 1 row: %s, %v", plain, err)
	}
	job.ScheduledAt = when.Add(time.Second)
	if _, err := client.materialize(job); err == nil {
		t.Fatal("version 1 row opened after its schedule moved")
	}
}

package core

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestCountsByQueue(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true})
	assertNoQueues(t, client)
	if err := client.Pause(ctx, "idle"); err != nil {
		t.Fatal(err)
	}
	seedCountJobs(t, client)
	got := allCounts(t, client)
	if len(got) != 3 {
		t.Fatalf("queues %d", len(got))
	}
	assertCount(t, got[0], QueueCount{Queue: DefaultQueue, Scheduled: 1, Cancelled: 1})
	// "idle" exists only because it was paused, so it reports paused.
	assertCount(t, got[1], QueueCount{Queue: "idle", Paused: true})
	assertCount(t, got[2], QueueCount{Queue: "mail", Running: 1, Discarded: 1})
	assertCountFilters(t, client)
}

func assertNoQueues(t *testing.T, client *Client) {
	t.Helper()
	n, err := client.Counts(context.Background(), nil)
	if err != nil || len(n) != 0 {
		t.Fatalf("empty counts %v %v", n, err)
	}
}

func seedCountJobs(t *testing.T, client *Client) {
	t.Helper()
	ctx := context.Background()
	mailA := mustInsert(t, ctx, client, "send", []byte(`{"n":1}`), &InsertOpts{Queue: "mail"})
	mailB := mustInsert(t, ctx, client, "send", []byte(`{"n":2}`), &InsertOpts{Queue: "mail"})
	mustInsert(t, ctx, client, "send", []byte(`{"n":3}`), &InsertOpts{ScheduledAt: time.Now().Add(time.Hour)})
	cancelled := mustInsert(t, ctx, client, "send", []byte(`{"n":4}`), nil)
	if err := client.Cancel(ctx, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_job SET state = 'running' WHERE id = $1`, mailB.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET state = 'discarded', finalized_at = $2 WHERE id = $1`,
		mailA.ID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
}

func allCounts(t *testing.T, client *Client) []QueueCount {
	t.Helper()
	got, err := client.Counts(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func assertCountFilters(t *testing.T, client *Client) {
	t.Helper()
	ctx := context.Background()
	mail, err := client.Counts(ctx, &CountOpts{Queue: "mail"})
	if err != nil || len(mail) != 1 || mail[0].Queue != "mail" {
		t.Fatalf("mail counts %v %v", mail, err)
	}
	missing, err := client.Counts(ctx, &CountOpts{Queue: "other"})
	if err != nil || len(missing) != 0 {
		t.Fatalf("missing %v %v", missing, err)
	}
	if _, err := client.Counts(ctx, &CountOpts{Queue: "*"}); err == nil {
		t.Fatal("accepted *")
	}
}

func assertCount(t *testing.T, got, want QueueCount) {
	t.Helper()
	if got != want {
		t.Fatalf("count %+v, want %+v", got, want)
	}
}

// Counts reports whether each queue is paused.
func TestCountsReportPaused(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true})
	for _, q := range []string{"a", "b"} {
		if _, err := client.Insert(ctx, "k", []byte(`{}`), &InsertOpts{Queue: q}); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Pause(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	paused := func() map[string]bool {
		counts, err := client.Counts(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for _, c := range counts {
			out[c.Queue] = c.Paused
		}
		return out
	}
	if got := paused(); !got["a"] || got["b"] {
		t.Fatalf("paused %v, want a only", got)
	}
	if err := client.Resume(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := paused(); got["a"] || got["b"] {
		t.Fatalf("paused after resume %v", got)
	}
}

// A job with no errors reports nil Errors, not an empty JSON array.
func TestRecordErrorsNilWhenEmpty(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{InsertOnly: true})
	res, err := client.Insert(ctx, "k", []byte(`{}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := client.Load(ctx, res.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Errors != nil {
		t.Fatalf("Errors = %q, want nil", rec.Errors)
	}
	if _, err := testPool.Exec(ctx, `
		UPDATE cleat_job SET errors = '[{"at":"2026-01-01T00:00:00Z","error":"boom"}]' WHERE id = $1`, res.ID); err != nil {
		t.Fatal(err)
	}
	list, err := client.List(ctx, nil)
	if err != nil || len(list) != 1 {
		t.Fatalf("list %v %v", list, err)
	}
	if !strings.Contains(string(list[0].Errors), "boom") {
		t.Fatalf("Errors = %q", list[0].Errors)
	}
}

package core

import (
	"context"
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
	assertCount(t, got[1], QueueCount{Queue: "idle"})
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

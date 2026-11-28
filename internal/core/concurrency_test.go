package core

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestGlobalClaimLock(t *testing.T) {
	reset(t)
	ctx := context.Background()
	cfg := Config{
		InsertOnly: true,
		Queues: map[string]QueueConfig{
			DefaultQueue: {MaxWorkers: 2, Concurrency: &Concurrency{Global: 1}},
		},
	}
	first := newDev(t, cfg)
	second := newDev(t, cfg)
	for n := 1; n <= 2; n++ {
		if _, err := first.Insert(ctx, "alpha", []byte(`{"n":1}`), nil); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := 0
	claim := func(c *Client) {
		defer wg.Done()
		<-start
		jobs, err := c.lockSlow(ctx, DefaultQueue, []string{"alpha"}, 4, time.Now().Add(time.Second), []string{})
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		claimed += len(jobs)
		mu.Unlock()
	}
	wg.Add(2)
	go claim(first)
	go claim(second)
	close(start)
	wg.Wait()
	if claimed != 1 {
		t.Fatalf("claimed %d jobs", claimed)
	}
}

func TestOneClaimRespectsGlobalCount(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := globalClient(t, &Concurrency{Global: 1})
	insertKind(t, ctx, client, "alpha", 4)
	jobs := claimReady(t, ctx, client, []string{"alpha"})
	if len(jobs) != 1 {
		t.Fatalf("claimed %d", len(jobs))
	}
}

func TestOneClaimCountsEachKind(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := globalClient(t, &Concurrency{Global: 1, ByKind: true})
	insertKind(t, ctx, client, "alpha", 2)
	insertKind(t, ctx, client, "beta", 2)
	jobs := claimReady(t, ctx, client, []string{"alpha", "beta"})
	if len(jobs) != 2 || jobs[0].Kind == jobs[1].Kind {
		t.Fatalf("claimed %d", len(jobs))
	}
}

func globalClient(t *testing.T, rule *Concurrency) *Client {
	t.Helper()
	return newDev(t, Config{
		InsertOnly: true,
		Queues: map[string]QueueConfig{
			DefaultQueue: {MaxWorkers: 4, Concurrency: rule},
		},
	})
}

func insertKind(t *testing.T, ctx context.Context, client *Client, kind string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := client.Insert(ctx, kind, []byte(`{}`), nil); err != nil {
			t.Fatal(err)
		}
	}
}

func claimReady(t *testing.T, ctx context.Context, client *Client, kinds []string) []storedJob {
	t.Helper()
	jobs, err := client.lockSlow(ctx, DefaultQueue, kinds, 4, time.Now().Add(time.Second), []string{})
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func TestConcurrencyGlobalAndLocal(t *testing.T) {
	reset(t)
	testGlobalLimit(t)
	reset(t)
	testLocalByKind(t)
}

func blockJobs(started chan string, release <-chan struct{}) Handler {
	return func(ctx context.Context, job *Job) error {
		started <- job.Kind
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func testGlobalLimit(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	started := make(chan string, 4)
	release := make(chan struct{})
	workers := NewWorkers()
	block := blockJobs(started, release)
	if err := workers.Add("alpha", block); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("beta", block); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers: workers,
		Queues:  map[string]QueueConfig{DefaultQueue: {MaxWorkers: 4, Concurrency: &Concurrency{Global: 1}}},
	})
	a1, err := client.Insert(ctx, "alpha", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	a2, err := client.Insert(ctx, "alpha", []byte(`{"n":2}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("global limit let nothing start")
	}
	time.Sleep(50 * time.Millisecond)
	if len(started) != 0 {
		t.Fatal("global limit allowed a second job")
	}
	assertNotRunning(t, a2.ID, "second job state %s")
	close(release)
	waitCompleted(t, a1.ID, a2.ID)
	if err := client.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func testLocalByKind(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	started := make(chan string, 4)
	release := make(chan struct{})
	workers := NewWorkers()
	block := blockJobs(started, release)
	if err := workers.Add("alpha", block); err != nil {
		t.Fatal(err)
	}
	if err := workers.Add("beta", block); err != nil {
		t.Fatal(err)
	}
	client := newDev(t, Config{
		Workers: workers,
		Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 4, Concurrency: &Concurrency{
			Local:  1,
			ByKind: true,
		}}},
	})
	same, err := client.Insert(ctx, "alpha", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	again, err := client.Insert(ctx, "alpha", []byte(`{"n":2}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.Insert(ctx, "beta", []byte(`{"n":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	seen := awaitKinds(t, started, 2)
	time.Sleep(50 * time.Millisecond)
	if seen["alpha"] != 1 || seen["beta"] != 1 {
		t.Fatalf("starts %v", seen)
	}
	assertNotRunning(t, again.ID, "same kind exceeded the local limit: %s")
	close(release)
	waitCompleted(t, same.ID, again.ID, other.ID)
}

func awaitKinds(t *testing.T, started <-chan string, want int) map[string]int {
	t.Helper()
	seen := map[string]int{}
	deadline := time.After(2 * time.Second)
	for len(seen) < want {
		select {
		case kind := <-started:
			seen[kind]++
		case <-deadline:
			t.Fatalf("local by kind started %v", seen)
		}
	}
	return seen
}

func assertNotRunning(t *testing.T, id int64, format string) {
	t.Helper()
	state, _, _, _ := jobRow(t, id)
	if state == StateRunning || state == StateCompleted {
		t.Fatalf(format, state)
	}
}

func waitCompleted(t *testing.T, ids ...int64) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		for _, id := range ids {
			state, _, _, _ := jobRow(t, id)
			if state != StateCompleted {
				return false
			}
		}
		return true
	})
}

// A rule in one client's QueueConfig is stored on the queue, so a client
// built without it, and an insert-only client, still follow it.
func TestConfigRuleBindsClientsWithoutIt(t *testing.T) {
	reset(t)
	ctx := context.Background()
	workers := NewWorkers()
	if err := workers.Add("work", func(context.Context, *Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	configured := newDev(t, Config{Workers: workers, Queues: map[string]QueueConfig{
		DefaultQueue: {MaxWorkers: 5, Concurrency: &Concurrency{Global: 1, ByArgs: []string{"tenant"}}},
	}})
	if _, err := configured.Insert(ctx, "work", []byte(`{"tenant":"a","n":0}`), nil); err != nil {
		t.Fatal(err)
	}
	inserter := newDev(t, Config{InsertOnly: true})
	for i := 1; i <= 2; i++ {
		if _, err := inserter.Insert(ctx, "work", fmt.Appendf(nil, `{"tenant":"a","n":%d}`, i), nil); err != nil {
			t.Fatal(err)
		}
	}
	var missing int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_job WHERE partition_args IS NULL`).Scan(&missing); err != nil {
		t.Fatal(err)
	}
	if missing != 0 {
		t.Fatalf("%d rows were inserted without their partition", missing)
	}
	plain := newDev(t, Config{Workers: workers, Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 5}}})
	got, err := plain.lockJobs(ctx, DefaultQueue, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("client without the rule started %d jobs of one tenant, limit is 1", len(got))
	}
}

// SetConcurrency outranks config. A rule stored from config follows the config
// of the client that starts next.
func TestSetConcurrencyOutranksConfig(t *testing.T) {
	reset(t)
	ctx := context.Background()
	stored := func() int {
		var n int
		if err := testPool.QueryRow(ctx, `SELECT concurrency_global FROM cleat_queue WHERE name = $1`, DefaultQueue).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	withGlobal := func(n int) *Client {
		return newDev(t, Config{Queues: map[string]QueueConfig{DefaultQueue: {MaxWorkers: 5, Concurrency: &Concurrency{Global: n}}}})
	}
	if err := withGlobal(1).publishRules(ctx); err != nil {
		t.Fatal(err)
	}
	if err := withGlobal(3).publishRules(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stored(); got != 3 {
		t.Fatalf("config rule was not refreshed: %d", got)
	}
	if err := withGlobal(3).SetConcurrency(ctx, DefaultQueue, Concurrency{Global: 2}); err != nil {
		t.Fatal(err)
	}
	if err := withGlobal(1).publishRules(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stored(); got != 2 {
		t.Fatalf("config replaced a SetConcurrency rule: %d", got)
	}
}

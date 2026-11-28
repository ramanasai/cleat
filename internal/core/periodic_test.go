package core

import (
	"context"
	"testing"
	"time"
)

func TestDurableScheduleCatchesUpOnce(t *testing.T) {
	reset(t)
	ctx := context.Background()
	client := newDev(t, Config{
		Periodic: []Periodic{{
			Name:    "hourly",
			Kind:    "tick",
			Every:   time.Hour,
			Durable: true,
		}},
	})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		var n int
		err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM cleat_periodic_schedule WHERE name = 'hourly' AND next_run > now()`).Scan(&n)
		return err == nil && n == 1
	})
	if n := countJobs(t); n != 0 {
		t.Fatalf("arming the schedule inserted %d jobs", n)
	}
	if _, err := testPool.Exec(ctx, `UPDATE cleat_periodic_schedule SET next_run = now() - interval '1 minute' WHERE name = 'hourly'`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return countJobs(t) == 1 })
	time.Sleep(80 * time.Millisecond)
	if n := countJobs(t); n != 1 {
		t.Fatalf("missed boundary inserted %d jobs", n)
	}
}

// Leadership moves between two clients that share a durable schedule. No
// occurrence is inserted twice: occurrences stay at least half an interval apart.
func TestDurableScheduleAcrossHandovers(t *testing.T) {
	reset(t)
	ctx := context.Background()
	const every = 300 * time.Millisecond
	cfg := Config{
		InsertOnly: false,
		LeaseFor:   600 * time.Millisecond,
		Periodic:   []Periodic{{Name: "tick", Kind: "tick", Every: every, Durable: true}},
		// No workers for "tick", so occurrences stay in the table to be counted.
		Queues: map[string]QueueConfig{"other": {MaxWorkers: 1}},
	}
	a, b := newDev(t, cfg), newDev(t, cfg)
	for _, c := range []*Client{a, b} {
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 8 {
		time.Sleep(700 * time.Millisecond)
		c := []*Client{a, b}[i%2]
		stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := c.Stop(stopCtx); err != nil {
			t.Fatal(err)
		}
		cancel()
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := testPool.Query(ctx, `SELECT created_at FROM cleat_job WHERE kind = 'tick' ORDER BY created_at`)
	if err != nil {
		t.Fatal(err)
	}
	var times []time.Time
	for rows.Next() {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			t.Fatal(err)
		}
		times = append(times, at)
	}
	rows.Close()
	if len(times) < 5 {
		t.Fatalf("only %d occurrences in about 5.6s", len(times))
	}
	for i := 1; i < len(times); i++ {
		if gap := times[i].Sub(times[i-1]); gap < every/2 {
			t.Fatalf("occurrences %d and %d are %v apart, interval is %v", i-1, i, gap, every)
		}
	}
	t.Logf("%d occurrences", len(times))
}

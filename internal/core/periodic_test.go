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

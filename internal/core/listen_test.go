package core

import (
	"context"
	"testing"
	"time"
)

// The listener reconnects after its connection dies, and a stopped client
// leaves no subscribed connection in the pool.
func TestListenerReconnectsAndUnsubscribes(t *testing.T) {
	reset(t)
	ctx := context.Background()
	ran := make(chan struct{}, 1)
	workers := NewWorkers()
	if err := workers.Add("ping", func(context.Context, *Job) error {
		ran <- struct{}{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The poll is an hour, so only a wake notice can start the job.
	client := newDev(t, Config{Workers: workers, PollInterval: time.Hour})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	listeners := func() []int32 {
		rows, err := testPool.Query(ctx, `
			SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND query = 'LISTEN cleat_wake' AND pid <> pg_backend_pid()`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var pids []int32
		for rows.Next() {
			var pid int32
			if err := rows.Scan(&pid); err != nil {
				t.Fatal(err)
			}
			pids = append(pids, pid)
		}
		return pids
	}
	waitFor(t, 3*time.Second, func() bool { return client.listening.Load() && len(listeners()) == 1 })
	old := listeners()[0]
	if _, err := testPool.Exec(ctx, `SELECT pg_terminate_backend($1)`, old); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		pids := listeners()
		return client.listening.Load() && len(pids) == 1 && pids[0] != old
	})
	if _, err := client.Insert(ctx, "ping", []byte(`{}`), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("job did not run after the listener reconnected")
	}

	stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	// Ask every idle pooled connection whether it is still subscribed.
	for _, conn := range testPool.AcquireAllIdle(ctx) {
		var channels int
		err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_listening_channels()`).Scan(&channels)
		conn.Release()
		if err != nil {
			t.Fatal(err)
		}
		if channels != 0 {
			t.Fatal("a pooled connection is still subscribed after Stop")
		}
	}
}

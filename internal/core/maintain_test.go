package core

import (
	"context"
	"testing"
	"time"
)

func TestLeaderLeaseRescueAndRetention(t *testing.T) {
	reset(t)
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	t1 := base
	t2 := base
	one := newDev(t, Config{LeaseFor: 10 * time.Second, RescueAfter: time.Second, CompletedRetention: time.Millisecond, CancelledRetention: 1000 * time.Hour, DiscardedRetention: time.Millisecond,
		Now: func() time.Time { return t1 }})
	two := newDev(t, Config{LeaseFor: 10 * time.Second, RescueAfter: time.Second, Now: func() time.Time { return t2 }})

	ok, err := one.elect(ctx)
	if err != nil || !ok {
		t.Fatalf("first elect ok=%v err=%v", ok, err)
	}
	ok, err = two.elect(ctx)
	if err != nil || ok {
		t.Fatalf("second elect ok=%v err=%v", ok, err)
	}

	_, err = testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, attempt, max_attempts, kind, queue, scheduled_at, attempted_at, args)
		VALUES ('running', 1, 25, 'stuck', 'default', $1, $2, '{"a":1}')`,
		base, base.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := two.rescue(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := testPool.QueryRow(ctx, `SELECT state FROM cleat_job WHERE kind = 'stuck'`).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != StateRunning {
		t.Fatalf("non-leader rescued the job: %s", state)
	}
	if err := one.rescue(ctx); err != nil {
		t.Fatal(err)
	}
	var errorsText string
	if err := testPool.QueryRow(ctx, `SELECT state, errors::text FROM cleat_job WHERE kind = 'stuck'`).Scan(&state, &errorsText); err != nil {
		t.Fatal(err)
	}
	if state != StateRetryable || !containsText(errorsText, "abandoned") {
		t.Fatalf("state %s errors %s", state, errorsText)
	}

	old := base.Add(-time.Hour)
	_, err = testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, finalized_at, args)
		VALUES
			('completed', 1, 'old-completed', 'default', $1, $1, '{"a":1}'),
			('cancelled', 1, 'old-cancelled', 'default', $1, $1, '{"a":1}'),
			('discarded', 1, 'old-discarded', 'default', $1, $1, '{"a":1}'),
			('pending', 1, 'stay-pending', 'default', $1, NULL, '{"a":1}')`, old)
	if err != nil {
		t.Fatal(err)
	}
	if err := two.retain(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "old-completed") != 1 {
		t.Fatal("non-leader deleted a completed job")
	}
	if err := one.retain(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "old-completed") != 0 || countKind(t, "old-discarded") != 0 {
		t.Fatal("retention did not delete expired terminal jobs")
	}
	if countKind(t, "old-cancelled") != 1 || countKind(t, "stay-pending") != 1 {
		t.Fatal("retention deleted a cancelled or pending job")
	}

	t2 = base.Add(11 * time.Second)
	ok, err = two.elect(ctx)
	if err != nil || !ok {
		t.Fatalf("expired lease elect ok=%v err=%v", ok, err)
	}
	ok, err = one.elect(ctx)
	if err != nil || ok {
		t.Fatalf("old leader kept the lease ok=%v err=%v", ok, err)
	}
}

func TestStopReleasesLease(t *testing.T) {
	reset(t)
	ctx := context.Background()
	one := newDev(t, Config{LeaseFor: time.Hour})
	two := newDev(t, Config{LeaseFor: time.Hour})
	if err := one.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		var id string
		err := testPool.QueryRow(ctx, `SELECT leader_id FROM cleat_leader WHERE name = 'default'`).Scan(&id)
		return err == nil && id == one.id
	})
	if err := one.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_leader WHERE leader_id = $1`, one.id).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatal("stopped client kept the lease")
	}
	ok, err := two.elect(ctx)
	if err != nil || !ok {
		t.Fatalf("released lease elect ok=%v err=%v", ok, err)
	}
}

func TestPeriodicSchedules(t *testing.T) {
	reset(t)
	ctx := context.Background()
	clock := time.Date(2026, 4, 2, 10, 30, 0, 0, time.UTC)
	leader := newDev(t, Config{Periodic: []Periodic{
		{Kind: "interval", Args: []byte(`{}`), Every: time.Minute},
		{Kind: "hourly", Args: []byte(`{}`), Cron: "0 * * * *"},
		{Kind: "boot", Args: []byte(`{}`), Every: time.Hour, RunOnStart: true},
	}, Now: func() time.Time { return clock }})
	ok, err := leader.elect(ctx)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if err := leader.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "interval") != 0 || countKind(t, "hourly") != 0 {
		t.Fatal("schedules fired before their interval elapsed")
	}
	if countKind(t, "boot") != 1 {
		t.Fatal("run-on-start did not insert")
	}
	if err := leader.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "boot") != 1 {
		t.Fatal("run-on-start inserted twice")
	}

	clock = clock.Add(time.Minute)
	if err := leader.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "interval") != 1 {
		t.Fatalf("interval count %d", countKind(t, "interval"))
	}
	if err := leader.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "interval") != 1 {
		t.Fatal("interval inserted twice at the same time")
	}

	clock = time.Date(2026, 4, 2, 11, 0, 1, 0, time.UTC)
	if err := leader.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "hourly") != 1 {
		t.Fatalf("cron count %d", countKind(t, "hourly"))
	}

	follower := newDev(t, Config{Periodic: []Periodic{{Kind: "follower", Args: []byte(`{}`), Every: time.Millisecond}}})
	if err := follower.evaluatePeriodic(ctx); err != nil {
		t.Fatal(err)
	}
	if countKind(t, "follower") != 0 {
		t.Fatal("non-leader inserted a periodic job")
	}
}

func countKind(t *testing.T, kind string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM cleat_job WHERE kind = $1`, kind).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A client whose clock runs an hour ahead must not take a lease that the
// database clock says is still live.
func TestLeaseIgnoresSkewedClientClock(t *testing.T) {
	reset(t)
	ctx := context.Background()
	holder := newDev(t, Config{LeaseFor: 10 * time.Second})
	if ok, err := holder.elect(ctx); err != nil || !ok {
		t.Fatalf("holder elect %v %v", ok, err)
	}
	skewed := newDev(t, Config{LeaseFor: 10 * time.Second})
	skewed.cfg.Now = func() time.Time { return time.Now().Add(time.Hour) }
	if ok, err := skewed.elect(ctx); err != nil || ok {
		t.Fatalf("skewed client took a live lease: ok=%v err=%v", ok, err)
	}
}

// A leader that has not renewed within LeaseFor stops acting as leader.
func TestLeaderStepsDownWhenLeaseLapses(t *testing.T) {
	reset(t)
	ctx := context.Background()
	leader := newDev(t, Config{LeaseFor: 300 * time.Millisecond})
	if ok, err := leader.elect(ctx); err != nil || !ok {
		t.Fatalf("elect %v %v", ok, err)
	}
	if !leader.isLeader() {
		t.Fatal("not leader right after election")
	}
	time.Sleep(400 * time.Millisecond)
	if leader.isLeader() {
		t.Fatal("still acting as leader after the lease lapsed")
	}
}

// A queue's own rescue threshold overrides the leader's, whether it came from
// SetRescueAfter or from another client's QueueConfig. Clearing it restores
// the leader's threshold.
func TestPerQueueRescueAfter(t *testing.T) {
	reset(t)
	ctx := context.Background()
	leader := newDev(t, Config{RescueAfter: time.Hour})
	if ok, err := leader.elect(ctx); err != nil || !ok {
		t.Fatalf("elect %v %v", ok, err)
	}
	// Another client works "downloads" with a long threshold and publishes it on Start.
	downloads := newDev(t, Config{Queues: map[string]QueueConfig{"downloads": {MaxWorkers: 1, RescueAfter: 20 * time.Minute}}})
	if err := downloads.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var stored int64
	if err := testPool.QueryRow(ctx, `SELECT rescue_after_ns FROM cleat_queue WHERE name = 'downloads'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if time.Duration(stored) != 20*time.Minute {
		t.Fatalf("stored rescue threshold %v", time.Duration(stored))
	}
	if err := leader.SetRescueAfter(ctx, "scans", 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	running := func(queue string, age time.Duration) int64 {
		var id int64
		if err := testPool.QueryRow(ctx, `
			INSERT INTO cleat_job (state, attempt, max_attempts, kind, queue, scheduled_at, attempted_at, args)
			VALUES ('running', 1, 5, 'k', $1, now(), now() - $2::bigint * interval '1 microsecond', '{}') RETURNING id`,
			queue, age.Microseconds()).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	scan := running("scans", time.Second)            // past its own 200ms
	download := running("downloads", 10*time.Minute) // inside its own 20m
	other := running("other", time.Second)           // inside the leader's 1h
	if err := leader.rescue(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[int64]string{scan: StateRetryable, download: StateRunning, other: StateRunning} {
		if state, _, _, _ := jobRow(t, id); state != want {
			t.Errorf("job %d is %s, want %s", id, state, want)
		}
	}
	// Clearing the scans threshold puts it back on the leader's hour.
	if err := leader.SetRescueAfter(ctx, "scans", 0); err != nil {
		t.Fatal(err)
	}
	again := running("scans", time.Second)
	if err := leader.rescue(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := jobRow(t, again); state != StateRunning {
		t.Errorf("after clearing, job %d is %s, want running", again, state)
	}
	if err := leader.SetRescueAfter(ctx, "scans", -time.Second); err == nil {
		t.Error("negative threshold accepted")
	}
	if _, err := New(testPool, Config{Profile: ProfileDev, Queues: map[string]QueueConfig{"q": {MaxWorkers: 1, RescueAfter: -time.Second}}}); err == nil {
		t.Error("negative QueueConfig.RescueAfter accepted")
	}
}

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestStressInvariants runs three clients against one database for a while,
// with every feature mixed together, then checks the invariants that must hold
// no matter how the work interleaved. It is skipped unless CLEAT_STRESS=1.
// CLEAT_STRESS_FOR sets how long inserts continue (default 2m).
func TestStressInvariants(t *testing.T) {
	if os.Getenv("CLEAT_STRESS") != "1" {
		t.Skip("set CLEAT_STRESS=1 to run")
	}
	runFor := 2 * time.Minute
	if v := os.Getenv("CLEAT_STRESS_FOR"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		runFor = d
	}
	reset(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `CREATE TABLE IF NOT EXISTS cleat_test_effect (job_id bigint NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `TRUNCATE cleat_test_effect`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(context.Background(), `DROP TABLE IF EXISTS cleat_test_effect`) })

	s := newStress()
	if os.Getenv("CLEAT_STRESS_PROFILE") == "production" {
		var err error
		if s.kem, err = NewKEMKey768("stress-kem"); err != nil {
			t.Fatal(err)
		}
		if s.signer, err = NewSigner("stress-signer"); err != nil {
			t.Fatal(err)
		}
	}
	clients := make([]*Client, 3)
	for i := range clients {
		clients[i] = s.client(t)
		if err := clients[i].Start(ctx); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	spawn := func(fn func(r *rand.Rand)) {
		wg.Add(1)
		seed := rand.Uint64()
		go func() {
			defer wg.Done()
			fn(rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)))
		}()
	}
	for range 4 {
		spawn(func(r *rand.Rand) { s.insertLoop(t, ctx, clients, r, stop) })
	}
	spawn(func(r *rand.Rand) { s.workflowLoop(t, ctx, clients, r, stop) })
	spawn(func(r *rand.Rand) { s.uniqueLoop(t, ctx, clients, r, stop) })
	spawn(func(r *rand.Rand) { s.cancelLoop(ctx, clients, r, stop) })
	spawn(func(r *rand.Rand) { s.churnLoop(t, ctx, clients[0], stop) })
	spawn(func(r *rand.Rand) { s.batchLoop(t, ctx, clients, r, stop) })
	spawn(func(r *rand.Rand) { s.pauseLoop(t, ctx, clients, r, stop) })

	time.Sleep(runFor)
	close(stop)
	wg.Wait()
	if err := clients[0].Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := clients[1].Resume(ctx, "batch"); err != nil {
		t.Fatal(err)
	}
	s.signalAll(t, ctx, clients[1])
	s.drain(t, ctx)
	s.check(t, ctx)
}

type stressWorkflow struct {
	id    int64
	tasks []WorkflowTask
	fail  map[string]bool
}

type stress struct {
	seq atomic.Int64
	// With CLEAT_STRESS_PROFILE=production every job is sealed and signed.
	kem    *KEMKey
	signer *Signer

	mu        sync.Mutex
	tenantRun map[string]int
	tenantMax map[string]int
	keyBusy   map[string]bool
	keyOrder  map[string][]int64
	overlap   []string
	snoozed   map[int64]bool
	cancelled map[int64]bool
	ids       map[string][]int64
	flows     []stressWorkflow
	ghostRan  atomic.Int32
}

func newStress() *stress {
	return &stress{
		tenantRun: map[string]int{}, tenantMax: map[string]int{},
		keyBusy: map[string]bool{}, keyOrder: map[string][]int64{},
		snoozed: map[int64]bool{}, cancelled: map[int64]bool{}, ids: map[string][]int64{},
	}
}

func (s *stress) config() Config {
	record := func(ctx context.Context, tx pgx.Tx, job *Job) error {
		_, err := tx.Exec(ctx, `INSERT INTO cleat_test_effect (job_id) VALUES ($1)`, job.ID)
		return err
	}
	w := NewWorkers()
	must := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	must(w.AddComplete("ok", func(context.Context, *Job) error { return nil }, record))
	must(w.AddComplete("flaky", func(_ context.Context, job *Job) error {
		if job.Attempt < 3 {
			return fmt.Errorf("flaky attempt %d", job.Attempt)
		}
		return nil
	}, record))
	must(w.Add("doomed", func(context.Context, *Job) error { return errors.New("always fails") }))
	must(w.AddComplete("snooze", func(_ context.Context, job *Job) error {
		s.mu.Lock()
		first := !s.snoozed[job.ID]
		s.snoozed[job.ID] = true
		s.mu.Unlock()
		if first {
			return Snooze(30 * time.Millisecond)
		}
		return nil
	}, record))
	must(w.AddComplete("panic", func(_ context.Context, job *Job) error {
		if job.Attempt == 1 {
			panic("first attempt panics")
		}
		return nil
	}, record))
	// The first attempt outlives RescueAfter, so the leader may rescue it and a
	// second attempt may finish first. Exactly one completion must count.
	must(w.AddComplete("slow", func(ctx context.Context, job *Job) error {
		if job.Attempt == 1 {
			select {
			case <-time.After(1500 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}, record))
	must(w.Add("limited", func(_ context.Context, job *Job) error {
		var args struct{ Tenant string }
		_ = json.Unmarshal(job.Args, &args)
		s.mu.Lock()
		s.tenantRun[args.Tenant]++
		if s.tenantRun[args.Tenant] > s.tenantMax[args.Tenant] {
			s.tenantMax[args.Tenant] = s.tenantRun[args.Tenant]
		}
		s.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		s.mu.Lock()
		s.tenantRun[args.Tenant]--
		s.mu.Unlock()
		return nil
	}))
	must(w.Add("seq", func(_ context.Context, job *Job) error {
		var args struct{ Key string }
		_ = json.Unmarshal(job.Args, &args)
		s.mu.Lock()
		if s.keyBusy[args.Key] {
			s.overlap = append(s.overlap, args.Key)
		}
		s.keyBusy[args.Key] = true
		s.keyOrder[args.Key] = append(s.keyOrder[args.Key], job.ID)
		s.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		s.mu.Lock()
		s.keyBusy[args.Key] = false
		s.mu.Unlock()
		return nil
	}))
	must(w.Add("uniq", func(context.Context, *Job) error { return nil }))
	must(w.AddComplete("member", func(context.Context, *Job) error { return nil }, record))
	must(w.Add("ghost", func(context.Context, *Job) error { s.ghostRan.Add(1); return nil }))
	must(w.Add("wf", func(_ context.Context, job *Job) error {
		var args struct{ Fail bool }
		_ = json.Unmarshal(job.Args, &args)
		if args.Fail {
			return errors.New("designed to fail")
		}
		return nil
	}))
	return Config{
		Workers:         w,
		PollInterval:    20 * time.Millisecond,
		RescueAfter:     time.Second,
		LeaseFor:        2 * time.Second,
		DeadLetterQueue: "dead",
		UniquenessKey:   []byte("stress-uniqueness-key"),
		RetryDelay:      func(int, error) time.Duration { return 20 * time.Millisecond },
		Queues: map[string]QueueConfig{
			DefaultQueue: {MaxWorkers: 8},
			"limited":    {MaxWorkers: 8, Concurrency: &Concurrency{Global: 2, ByArgs: []string{"tenant"}}},
			"dead":       {MaxWorkers: 2},
			"batch":      {MaxWorkers: 4},
		},
	}
}

// client builds one stress client in the dev profile, or in production when
// keys are set.
func (s *stress) client(t *testing.T) *Client {
	t.Helper()
	cfg := s.config()
	if s.kem == nil {
		return newDev(t, cfg)
	}
	cfg.Profile = ProfileProduction
	cfg.KEMKeys = []*KEMKey{s.kem}
	cfg.CurrentKEM = s.kem.ID
	cfg.Signer = s.signer
	client, err := New(testPool, cfg)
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

func (s *stress) remember(kind string, id int64) {
	s.mu.Lock()
	s.ids[kind] = append(s.ids[kind], id)
	s.mu.Unlock()
}

func (s *stress) insertLoop(t *testing.T, ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	kinds := []string{"ok", "ok", "flaky", "doomed", "snooze", "panic", "limited", "limited", "seq", "seq", "ghost"}
	for {
		select {
		case <-stop:
			return
		default:
		}
		c := clients[r.IntN(len(clients))]
		kind := kinds[r.IntN(len(kinds))]
		// A slow job holds a worker for 1.5s, so keep them rare enough that the
		// workers keep up. The test checks correctness, not overload.
		if r.IntN(60) == 0 {
			kind = "slow"
		}
		n := s.seq.Add(1)
		var opts InsertOpts
		args := fmt.Sprintf(`{"n":%d}`, n)
		switch kind {
		case "doomed":
			opts.MaxAttempts = 2
		case "flaky":
			opts.MaxAttempts = 5
		case "slow":
			opts.MaxAttempts = 5
		case "limited":
			opts.Queue = "limited"
			args = fmt.Sprintf(`{"n":%d,"tenant":"t%d"}`, n, r.IntN(4))
		case "seq":
			opts.Sequence = &SequenceOpts{ByArgs: []string{"key"}}
			args = fmt.Sprintf(`{"n":%d,"key":"k%d"}`, n, r.IntN(5))
		case "ghost":
			// Inserted on a transaction that rolls back, so it must never exist.
			tx, err := testPool.Begin(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := c.InsertTx(ctx, tx, "ghost", []byte(args), nil); err != nil {
				t.Error(err)
			}
			_ = tx.Rollback(ctx)
			continue
		}
		// A sequence runs in insertion order, so a low-priority head would hold its
		// whole key behind the rest of the queue. Priority is mixed only elsewhere.
		if r.IntN(10) == 0 && kind != "seq" {
			opts.Priority = 1 + r.IntN(4)
		}
		if r.IntN(8) == 0 {
			opts.ScheduledAt = time.Now().Add(time.Duration(r.IntN(500)) * time.Millisecond)
		}
		res, err := c.Insert(ctx, kind, []byte(args), &opts)
		if err != nil {
			t.Errorf("insert %s: %v", kind, err)
			return
		}
		s.remember(kind, res.ID)
		time.Sleep(time.Duration(3+r.IntN(10)) * time.Millisecond)
	}
}

func (s *stress) uniqueLoop(t *testing.T, ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		var wg sync.WaitGroup
		u := r.IntN(20)
		for range 4 {
			wg.Add(1)
			go func(c *Client) {
				defer wg.Done()
				if _, err := c.Insert(ctx, "uniq", fmt.Appendf(nil, `{"u":%d}`, u), &InsertOpts{Unique: &UniqueOpts{ByArgs: true}}); err != nil {
					t.Errorf("unique insert: %v", err)
				}
			}(clients[r.IntN(len(clients))])
		}
		wg.Wait()
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *stress) cancelLoop(ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	kinds := []string{"ok", "flaky", "doomed", "snooze", "panic", "slow"}
	for {
		select {
		case <-stop:
			return
		case <-time.After(15 * time.Millisecond):
		}
		kind := kinds[r.IntN(len(kinds))]
		s.mu.Lock()
		list := s.ids[kind]
		var id int64
		if len(list) > 0 {
			// Mostly recent jobs, which are likely still queued or running.
			back := min(len(list), 40)
			id = list[len(list)-1-r.IntN(back)]
		}
		s.mu.Unlock()
		if id == 0 {
			continue
		}
		if err := clients[r.IntN(len(clients))].Cancel(ctx, id); err == nil {
			s.mu.Lock()
			s.cancelled[id] = true
			s.mu.Unlock()
		}
	}
}

func (s *stress) churnLoop(t *testing.T, ctx context.Context, c *Client, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(7 * time.Second):
		}
		stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := c.Stop(stopCtx)
		cancel()
		if err != nil {
			t.Errorf("churn stop: %v", err)
			return
		}
		time.Sleep(300 * time.Millisecond)
		if err := c.Start(ctx); err != nil {
			t.Errorf("churn start: %v", err)
			return
		}
	}
}

func (s *stress) workflowLoop(t *testing.T, ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(40 * time.Millisecond):
		}
		n := 3 + r.IntN(8)
		var tasks []WorkflowTask
		fail := map[string]bool{}
		for i := range n {
			name := fmt.Sprintf("t%d", i)
			task := WorkflowTask{Name: name, Kind: "wf", MaxAttempts: 1}
			used := map[int]bool{}
			for range r.IntN(3) {
				if i == 0 {
					break
				}
				p := r.IntN(i)
				if !used[p] {
					used[p] = true
					task.DependsOn = append(task.DependsOn, fmt.Sprintf("t%d", p))
				}
			}
			if i > 0 && r.IntN(4) == 0 {
				p := r.IntN(i)
				if !used[p] {
					task.AfterFailed = []string{fmt.Sprintf("t%d", p)}
				}
			}
			if r.IntN(6) == 0 {
				task.WaitSignal = "go"
			}
			fail[name] = r.IntN(4) == 0
			task.Args = fmt.Appendf(nil, `{"fail":%t}`, fail[name])
			tasks = append(tasks, task)
		}
		flow, err := clients[r.IntN(len(clients))].InsertWorkflow(ctx, tasks)
		if err != nil {
			t.Errorf("insert workflow: %v", err)
			return
		}
		s.mu.Lock()
		s.flows = append(s.flows, stressWorkflow{id: flow.ID, tasks: tasks, fail: fail})
		s.mu.Unlock()
		if r.IntN(2) == 0 {
			go func(c *Client, id int64) {
				time.Sleep(time.Duration(r.IntN(200)) * time.Millisecond)
				_ = c.Signal(ctx, id, "go", nil)
			}(clients[r.IntN(len(clients))], flow.ID)
		}
	}
}

func (s *stress) signalAll(t *testing.T, ctx context.Context, c *Client) {
	s.mu.Lock()
	flows := append([]stressWorkflow(nil), s.flows...)
	s.mu.Unlock()
	for _, flow := range flows {
		for range 2 {
			if err := c.Signal(ctx, flow.id, "go", nil); err != nil {
				t.Errorf("signal %d: %v", flow.id, err)
			}
		}
	}
}

func (s *stress) drain(t *testing.T, ctx context.Context) {
	wait := 3 * time.Minute
	if v := os.Getenv("CLEAT_STRESS_DRAIN"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		wait = d
	}
	start := time.Now()
	defer func() { t.Logf("drained in %v", time.Since(start).Round(time.Second)) }()
	deadline := time.Now().Add(wait)
	for {
		var open int
		if err := testPool.QueryRow(ctx, `
			SELECT count(*) FROM cleat_job WHERE state NOT IN ('completed', 'cancelled', 'discarded')`).Scan(&open); err != nil {
			t.Fatal(err)
		}
		if open == 0 {
			return
		}
		if os.Getenv("CLEAT_STRESS_TRACE") == "1" && time.Now().Second()%5 == 0 {
			rows, _ := testPool.Query(ctx, `
				SELECT state::text, kind, count(*) FROM cleat_job
				WHERE state NOT IN ('completed', 'cancelled', 'discarded') GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 6`)
			line := ""
			for rows.Next() {
				var state, kind string
				var n int
				_ = rows.Scan(&state, &kind, &n)
				line += fmt.Sprintf(" %s/%s=%d", kind, state, n)
			}
			rows.Close()
			t.Logf("open %d:%s", open, line)
			heads, _ := testPool.Query(ctx, `
				WITH h AS (
					SELECT DISTINCT ON (args->>'key') args->>'key' AS k, id, priority, scheduled_at, sequence_key
					FROM cleat_job WHERE kind = 'seq' AND state NOT IN ('completed', 'cancelled', 'discarded')
					ORDER BY args->>'key', id
				)
				SELECT h.k, h.id, h.priority,
					(SELECT count(*) FROM cleat_job o WHERE o.queue = 'default' AND o.state IN ('available','scheduled','retryable') AND o.scheduled_at <= now()
					   AND (o.priority, o.scheduled_at, o.id) < (h.priority, h.scheduled_at, h.id)),
					(SELECT string_agg(e.id || ':' || e.state || ':' || e.kind, ',') FROM cleat_job e
					   WHERE e.sequence_key = h.sequence_key AND e.id < h.id AND e.state NOT IN ('completed','cancelled','discarded'))
				FROM h ORDER BY h.k`)
			for heads.Next() {
				var key string
				var id int64
				var prio, ahead int
				var blockers *string
				if err := heads.Scan(&key, &id, &prio, &ahead, &blockers); err != nil {
					t.Log(err)
				}
				t.Logf("  seq head %s: job %d priority %d, %d due rows ahead, blockers %v", key, id, prio, ahead, blockers)
			}
			heads.Close()
		}
		if time.Now().After(deadline) {
			rows, _ := testPool.Query(ctx, `
				SELECT state::text, kind, queue, count(*) FROM cleat_job
				WHERE state NOT IN ('completed', 'cancelled', 'discarded') GROUP BY 1, 2, 3`)
			for rows.Next() {
				var state, kind, queue string
				var n int
				_ = rows.Scan(&state, &kind, &queue, &n)
				t.Errorf("stuck: %d %s jobs of kind %s on %s", n, state, kind, queue)
			}
			rows.Close()
			t.Fatalf("%d jobs never finished", open)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (s *stress) check(t *testing.T, ctx context.Context) {
	q := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := testPool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	var total int
	for _, list := range s.ids {
		total += len(list)
	}
	t.Logf("jobs inserted: %d, workflows: %d, cancels that took: %d", total, len(s.flows), len(s.cancelled))

	// A complete callback commits at most once per job, and only for a completed job.
	if n := q(`SELECT count(*) FROM (SELECT job_id FROM cleat_test_effect GROUP BY job_id HAVING count(*) > 1) d`); n != 0 {
		t.Errorf("%d jobs committed their complete callback more than once", n)
	}
	if n := q(`
		SELECT count(*) FROM cleat_job j
		WHERE j.kind IN ('ok', 'flaky', 'snooze', 'panic', 'slow', 'member') AND j.state = 'completed'
		  AND NOT EXISTS (SELECT 1 FROM cleat_test_effect e WHERE e.job_id = j.id)`); n != 0 {
		t.Errorf("%d completed jobs have no callback effect", n)
	}
	if n := q(`
		SELECT count(*) FROM cleat_test_effect e JOIN cleat_job j ON j.id = e.job_id
		WHERE j.state <> 'completed'`); n != 0 {
		t.Errorf("%d jobs that did not complete committed a callback", n)
	}
	for id := range s.cancelled {
		if state, _, _, _ := jobRow(t, id); state != StateCancelled {
			t.Errorf("job %d was cancelled but ended %s", id, state)
		}
	}
	// Kinds that should complete, unless cancelled.
	for _, kind := range []string{"ok", "flaky", "snooze", "panic", "slow", "limited", "seq", "member"} {
		if n := q(`SELECT count(*) FROM cleat_job WHERE kind = $1 AND queue <> 'dead' AND state NOT IN ('completed', 'cancelled')`, kind); n != 0 {
			t.Errorf("%d %s jobs did not complete", n, kind)
		}
	}
	if n := q(`SELECT count(*) FROM cleat_job WHERE kind = 'doomed' AND queue <> 'dead' AND state NOT IN ('discarded', 'cancelled')`); n != 0 {
		t.Errorf("%d doomed jobs were not discarded", n)
	}
	// Every discarded job off the dead-letter queue has exactly one copy, and copies are not copied.
	if n := q(`
		SELECT count(*) FROM cleat_job j
		WHERE j.state = 'discarded' AND j.queue <> 'dead'
		  AND (SELECT count(*) FROM cleat_job c WHERE c.dead_letter_of = j.id) <> 1`); n != 0 {
		t.Errorf("%d discarded jobs do not have exactly one dead-letter copy", n)
	}
	if n := q(`SELECT count(*) FROM cleat_job c JOIN cleat_job cc ON cc.dead_letter_of = c.id WHERE c.queue = 'dead'`); n != 0 {
		t.Errorf("%d dead-letter copies were copied again", n)
	}
	if n := q(`SELECT count(*) FROM cleat_job WHERE errors::text LIKE '%verification failed%'`); n != 0 {
		t.Errorf("%d jobs failed signature or envelope verification", n)
	}
	if n := q(`SELECT count(*) FROM cleat_job WHERE kind = 'ghost'`); n != 0 || s.ghostRan.Load() != 0 {
		t.Errorf("rolled-back inserts exist (%d rows) or ran (%d)", n, s.ghostRan.Load())
	}
	// Arguments are sealed in production, so group by the uniqueness digest there.
	if n := q(`SELECT count(*) FROM (SELECT coalesce(args->>'u', encode(args_digest, 'hex')) FROM cleat_job WHERE kind = 'uniq' GROUP BY 1 HAVING count(*) <> 1) d`); n != 0 {
		t.Errorf("%d unique values have more than one job", n)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for tenant, most := range s.tenantMax {
		if most > 2 {
			t.Errorf("tenant %s ran %d jobs at once, limit is 2", tenant, most)
		}
	}
	if len(s.overlap) > 0 {
		t.Errorf("sequence keys ran two jobs at once: %v", s.overlap)
	}
	for key, order := range s.keyOrder {
		for i := 1; i < len(order); i++ {
			if order[i] <= order[i-1] {
				t.Errorf("sequence %s ran job %d after %d", key, order[i], order[i-1])
				break
			}
		}
	}
	checked := 0
	for _, flow := range s.flows {
		got := map[string]string{}
		rows, err := testPool.Query(ctx, `SELECT task_name, state::text FROM cleat_job WHERE workflow_id = $1 AND queue <> 'dead'`, flow.id)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var name, state string
			if err := rows.Scan(&name, &state); err != nil {
				t.Fatal(err)
			}
			got[name] = state
		}
		rows.Close()
		want := expectedWorkflow(flow)
		for name, state := range want {
			if got[name] != state {
				t.Errorf("workflow %d task %s: got %s, want %s (all %v)", flow.id, name, got[name], state, got)
				break
			}
		}
		if q(`SELECT count(*) FROM cleat_workflow WHERE id = $1 AND finalized_at IS NOT NULL`, flow.id) != 1 {
			t.Errorf("workflow %d is not finalized", flow.id)
		}
		checked++
	}
	t.Logf("workflows checked: %d", checked)
}

// expectedWorkflow derives each task's final state from the workflow rules.
// Tasks are listed in dependency order, so parents are decided first.
func expectedWorkflow(flow stressWorkflow) map[string]string {
	want := map[string]string{}
	for _, task := range flow.tasks {
		state := ""
		for _, dep := range task.DependsOn {
			if want[dep] != StateCompleted {
				state = StateCancelled
			}
		}
		for _, dep := range task.AfterFailed {
			if want[dep] == StateCompleted {
				state = StateCancelled
			}
		}
		if state == "" {
			state = StateCompleted
			if flow.fail[task.Name] {
				state = StateDiscarded
			}
		}
		want[task.Name] = state
	}
	return want
}

// batchLoop inserts held batches, sometimes adds a late member after release,
// and releases each batch. Every member must complete once.
func (s *stress) batchLoop(t *testing.T, ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		case <-time.After(30 * time.Millisecond):
		}
		c := clients[r.IntN(len(clients))]
		id := fmt.Sprintf("b%d-%d", n, r.Uint32())
		size := 1 + r.IntN(6)
		for i := range size {
			res, err := c.Insert(ctx, "member", fmt.Appendf(nil, `{"batch":%q,"i":%d}`, id, i), &InsertOpts{Queue: "batch", Hold: true, BatchID: id})
			if err != nil {
				t.Errorf("batch insert: %v", err)
				return
			}
			s.remember("member", res.ID)
		}
		if err := c.ReleaseBatch(ctx, id); err != nil {
			t.Errorf("release: %v", err)
			return
		}
		if r.IntN(4) == 0 {
			// A member held after release waits for another release.
			res, err := c.Insert(ctx, "member", fmt.Appendf(nil, `{"batch":%q,"late":true}`, id), &InsertOpts{Queue: "batch", Hold: true, BatchID: id})
			if err != nil {
				t.Errorf("late member: %v", err)
				return
			}
			s.remember("member", res.ID)
			if err := c.ReleaseBatch(ctx, id); err != nil {
				t.Errorf("second release: %v", err)
				return
			}
		}
	}
}

// pauseLoop pauses and resumes the batch queue from random clients.
func (s *stress) pauseLoop(t *testing.T, ctx context.Context, clients []*Client, r *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(200+r.IntN(800)) * time.Millisecond):
		}
		if err := clients[r.IntN(len(clients))].Pause(ctx, "batch"); err != nil {
			t.Errorf("pause: %v", err)
			return
		}
		time.Sleep(time.Duration(50+r.IntN(300)) * time.Millisecond)
		if err := clients[r.IntN(len(clients))].Resume(ctx, "batch"); err != nil {
			t.Errorf("resume: %v", err)
			return
		}
	}
}

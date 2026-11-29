package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Concurrency limits how many jobs run at once. Zero means that limit is off.
// ByKind and ByArgs split the count. A missing argument shares the empty bucket.
type Concurrency struct {
	Global int
	Local  int
	ByKind bool
	ByArgs []string
}

type concRule struct {
	global int
	local  int
	byKind bool
	byArgs []string
}

func (r concRule) active() bool {
	return r.global > 0 || r.local > 0
}

// partitioned reports whether the limit counts each kind or argument partition
// separately, so one full partition does not mean the queue is full.
func (r concRule) partitioned() bool {
	return r.byKind || len(r.byArgs) > 0
}

// SetConcurrency stores a limit that every client reads for the queue.
func (c *Client) SetConcurrency(ctx context.Context, queue string, rule Concurrency) error {
	if queue == "" || queue == "*" || len(queue) >= 128 {
		return fmt.Errorf("cleat: invalid queue %q", queue)
	}
	if rule.Global < 0 || rule.Local < 0 {
		return errors.New("cleat: concurrency limits must be zero or positive")
	}
	now := c.now()
	args := rule.ByArgs
	if args == nil {
		args = []string{}
	}
	_, err := c.pool.Exec(ctx, `
		INSERT INTO cleat_queue (
			name, created_at, updated_at, concurrency_set, concurrency_global, concurrency_local,
			concurrency_by_kind, concurrency_by_args, concurrency_source
		) VALUES ($1, $2, $2, true, $3, $4, $5, $6, 'api')
		ON CONFLICT (name) DO UPDATE SET
			updated_at = EXCLUDED.updated_at,
			concurrency_set = true,
			concurrency_global = EXCLUDED.concurrency_global,
			concurrency_local = EXCLUDED.concurrency_local,
			concurrency_by_kind = EXCLUDED.concurrency_by_kind,
			concurrency_by_args = EXCLUDED.concurrency_by_args,
			concurrency_source = 'api'`,
		queue, now, rule.Global, rule.Local, rule.ByKind, args)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.conc == nil {
		c.conc = map[string]Concurrency{}
	}
	c.conc[queue] = rule
	delete(c.ruleCache, queue)
	c.mu.Unlock()
	return nil
}

// publishRules stores each QueueConfig.Concurrency rule on its queue row, so a
// client that was built without that rule still enforces it. A rule set with
// SetConcurrency is never replaced. A rule stored from config is replaced by
// the config of the client that publishes next.
func (c *Client) publishRules(ctx context.Context) error {
	if c.rulesPublished.Load() {
		return nil
	}
	now := c.now()
	for name, q := range c.cfg.Queues {
		if q.RescueAfter > 0 {
			if err := c.storeRescueAfter(ctx, name, q.RescueAfter, now); err != nil {
				return err
			}
		}
		if q.Concurrency == nil {
			continue
		}
		rule := *q.Concurrency
		args := rule.ByArgs
		if args == nil {
			args = []string{}
		}
		if _, err := c.pool.Exec(ctx, `
			INSERT INTO cleat_queue (
				name, created_at, updated_at, concurrency_set, concurrency_global, concurrency_local,
				concurrency_by_kind, concurrency_by_args, concurrency_source
			) VALUES ($1, $2, $2, true, $3, $4, $5, $6, 'config')
			ON CONFLICT (name) DO UPDATE SET
				updated_at = EXCLUDED.updated_at,
				concurrency_set = true,
				concurrency_global = EXCLUDED.concurrency_global,
				concurrency_local = EXCLUDED.concurrency_local,
				concurrency_by_kind = EXCLUDED.concurrency_by_kind,
				concurrency_by_args = EXCLUDED.concurrency_by_args,
				concurrency_source = 'config'
			WHERE cleat_queue.concurrency_set = false OR cleat_queue.concurrency_source = 'config'`,
			name, now, rule.Global, rule.Local, rule.ByKind, args); err != nil {
			return err
		}
	}
	c.mu.Lock()
	c.ruleCache = nil
	c.mu.Unlock()
	c.rulesPublished.Store(true)
	return nil
}

// ruleCacheFor is how long an insert trusts the stored rule it last read.
const ruleCacheFor = time.Second

type cachedRule struct {
	rule concRule
	at   time.Time
}

// insertRule is the rule an insert uses to capture partition fields: the
// stored rule when one is set, otherwise this client's own config.
func (c *Client) insertRule(ctx context.Context, queue string) (concRule, error) {
	c.mu.Lock()
	cached, ok := c.ruleCache[queue]
	c.mu.Unlock()
	if ok && time.Since(cached.at) < ruleCacheFor {
		return cached.rule, nil
	}
	var set bool
	var global, local *int
	var byKind bool
	var byArgs []string
	err := c.pool.QueryRow(ctx, `
		SELECT concurrency_set, concurrency_global, concurrency_local, concurrency_by_kind, concurrency_by_args
		FROM cleat_queue WHERE name = $1`, queue).Scan(&set, &global, &local, &byKind, &byArgs)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return concRule{}, err
	}
	rule := c.ruleFromConfig(queue)
	if err == nil && set {
		rule = concRule{byKind: byKind, byArgs: byArgs}
		if global != nil {
			rule.global = *global
		}
		if local != nil {
			rule.local = *local
		}
	}
	c.mu.Lock()
	if c.ruleCache == nil {
		c.ruleCache = map[string]cachedRule{}
	}
	c.ruleCache[queue] = cachedRule{rule: rule, at: time.Now()}
	c.mu.Unlock()
	return rule, nil
}

func (c *Client) ruleFromConfig(queue string) concRule {
	c.mu.Lock()
	mem, ok := c.conc[queue]
	if !ok {
		if q, exists := c.cfg.Queues[queue]; exists && q.Concurrency != nil {
			mem = *q.Concurrency
			ok = true
		}
	}
	c.mu.Unlock()
	if !ok {
		return concRule{}
	}
	return concRule{global: mem.Global, local: mem.Local, byKind: mem.ByKind, byArgs: append([]string(nil), mem.ByArgs...)}
}

func (c *Client) loadRule(ctx context.Context, tx pgx.Tx, queue string) (concRule, error) {
	var set bool
	var global, local *int
	var byKind bool
	var byArgs []string
	err := tx.QueryRow(ctx, `
		SELECT concurrency_set, concurrency_global, concurrency_local, concurrency_by_kind, concurrency_by_args
		FROM cleat_queue WHERE name = $1`, queue).Scan(&set, &global, &local, &byKind, &byArgs)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return concRule{}, err
	}
	if err == nil && set {
		rule := concRule{byKind: byKind, byArgs: byArgs}
		if global != nil {
			rule.global = *global
		}
		if local != nil {
			rule.local = *local
		}
		return rule, nil
	}
	c.mu.Lock()
	mem, ok := c.conc[queue]
	if !ok {
		if q, exists := c.cfg.Queues[queue]; exists && q.Concurrency != nil {
			mem = *q.Concurrency
			ok = true
		}
	}
	c.mu.Unlock()
	if !ok {
		return concRule{}, nil
	}
	return concRule{global: mem.Global, local: mem.Local, byKind: mem.ByKind, byArgs: append([]string(nil), mem.ByArgs...)}, nil
}

// lockQueue holds the queue row until the claim commits. The next claim then
// counts jobs the previous claim already marked running.
func (c *Client) lockQueue(ctx context.Context, tx pgx.Tx, queue string) error {
	now := c.now()
	if _, err := tx.Exec(ctx, `
		INSERT INTO cleat_queue (name, created_at, updated_at)
		VALUES ($1, $2, $2)
		ON CONFLICT (name) DO NOTHING`, queue, now); err != nil {
		return err
	}
	var name string
	return tx.QueryRow(ctx, `SELECT name FROM cleat_queue WHERE name = $1 FOR UPDATE`, queue).Scan(&name)
}

// claimTally remembers the running count for each partition inside one claim.
// A later candidate in that claim adds to the remembered count instead of
// scanning running rows again.
type claimTally struct {
	n map[string]int
}

func (t *claimTally) add(key string) {
	if key == "" {
		return
	}
	if t.n == nil {
		t.n = map[string]int{}
	}
	t.n[key]++
}

func (c *Client) admit(ctx context.Context, tx pgx.Tx, queue, kind, partition string, rule concRule, tally *claimTally) (string, bool, error) {
	if !rule.active() {
		return "", true, nil
	}
	key := queue
	if rule.byKind {
		key += "\x00" + kind
	}
	if len(rule.byArgs) > 0 {
		key += "\x00" + partition
	}
	if rule.local > 0 && c.inflightCount(key) >= rule.local {
		return key, false, nil
	}
	if rule.global > 0 {
		n, err := c.runningCount(ctx, tx, key, queue, kind, partition, rule, tally)
		if err != nil {
			return key, false, err
		}
		if n >= rule.global {
			return key, false, nil
		}
	}
	return key, true, nil
}

func (c *Client) runningCount(ctx context.Context, tx pgx.Tx, key, queue, kind, partition string, rule concRule, tally *claimTally) (int, error) {
	if n, ok := tally.n[key]; ok {
		return n, nil
	}
	part := partition
	if part == "" {
		part = "{}"
	}
	var n int
	err := tx.QueryRow(ctx, `
		SELECT count(*) FROM cleat_job
		WHERE queue = $1 AND state = 'running'
		  AND ($2::bool = false OR kind = $3)
		  AND ($4::bool = false OR coalesce(partition_args, '{}'::jsonb) = $5::jsonb)`,
		queue, rule.byKind, kind, len(rule.byArgs) > 0, part).Scan(&n)
	if err != nil {
		return 0, err
	}
	if tally.n == nil {
		tally.n = map[string]int{}
	}
	tally.n[key] = n
	return n, nil
}

func (c *Client) inflightCount(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inflight[key]
}

func (c *Client) inflightAdd(key string, n int) {
	if key == "" || n == 0 {
		return
	}
	c.mu.Lock()
	if c.inflight == nil {
		c.inflight = map[string]int{}
	}
	c.inflight[key] += n
	if c.inflight[key] <= 0 {
		delete(c.inflight, key)
	}
	c.mu.Unlock()
}

func partitionMaterial(canonical []byte, keys []string) ([]byte, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	obj := make(map[string]string, len(keys))
	for _, key := range keys {
		obj[key] = lookupJSON(canonical, key)
	}
	return json.Marshal(obj)
}

// SetRescueAfter stores how long a job on queue may run before the leader
// rescues it. Zero clears the queue's value, so the leader's Config.RescueAfter
// applies again.
func (c *Client) SetRescueAfter(ctx context.Context, queue string, d time.Duration) error {
	if _, err := validQueue(queue); err != nil || queue == "" {
		return fmt.Errorf("cleat: invalid queue %q", queue)
	}
	if d < 0 {
		return errors.New("cleat: rescue threshold must not be negative")
	}
	return c.storeRescueAfter(ctx, queue, d, c.now())
}

func (c *Client) storeRescueAfter(ctx context.Context, queue string, d time.Duration, now time.Time) error {
	var ns any
	if d > 0 {
		ns = d.Nanoseconds()
	}
	_, err := c.pool.Exec(ctx, `
		INSERT INTO cleat_queue (name, created_at, updated_at, rescue_after_ns)
		VALUES ($1, $2, $2, $3)
		ON CONFLICT (name) DO UPDATE SET updated_at = EXCLUDED.updated_at, rescue_after_ns = EXCLUDED.rescue_after_ns`,
		queue, now, ns)
	return err
}

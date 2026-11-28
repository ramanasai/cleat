package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"
)

// Periodic is a schedule inserted only by the leader.
// Without Durable, the next run lives in memory and a leadership change can
// skip a boundary. Durable stores the next run, so a new leader inserts a
// missed boundary once and then waits for the following one.
// Set either Every or Cron. RunOnStart inserts one job when leadership is acquired.
type Periodic struct {
	Name       string
	Kind       string
	Args       []byte
	Every      time.Duration
	Cron       string
	RunOnStart bool
	Durable    bool
	Queue      string
	// Tags labels each inserted occurrence.
	Tags []string
}

type parsedPeriodic struct {
	Periodic
	sched cron.Schedule
}

func cronParser() cron.Parser {
	return cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
}

func parsePeriodic(items []Periodic) ([]parsedPeriodic, error) {
	parser := cronParser()
	out := make([]parsedPeriodic, len(items))
	for i, item := range items {
		parsed, err := parseOnePeriodic(parser, item)
		if err != nil {
			return nil, err
		}
		out[i] = parsed
	}
	return out, nil
}

func parseOnePeriodic(parser cron.Parser, item Periodic) (parsedPeriodic, error) {
	if item.Kind == "" {
		return parsedPeriodic{}, errString("cleat: periodic job kind is required")
	}
	if _, err := validTags(item.Tags); err != nil {
		return parsedPeriodic{}, err
	}
	if item.Durable && (item.Name == "" || len(item.Name) >= 128) {
		return parsedPeriodic{}, errString("cleat: durable schedule name length must be 1..127")
	}
	if (item.Every > 0) == (item.Cron != "") {
		return parsedPeriodic{}, errString("cleat: periodic job needs an interval or a five-field cron expression")
	}
	parsed := parsedPeriodic{Periodic: item}
	if item.Cron != "" {
		sched, err := parser.Parse(item.Cron)
		if err != nil {
			return parsedPeriodic{}, err
		}
		parsed.sched = sched
	}
	return parsed, nil
}

type errString string

func (e errString) Error() string { return string(e) }

func (c *Client) evaluatePeriodic(ctx context.Context) error {
	if c.cfg.InsertOnly || !c.isLeader() {
		return nil
	}
	for _, item := range c.dueMemorySchedules(c.now()) {
		if err := c.insertPeriodic(ctx, item); err != nil {
			return err
		}
	}
	return c.advanceDurables(ctx)
}

func (c *Client) dueMemorySchedules(now time.Time) []Periodic {
	var due []Periodic
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.periodic {
		item := c.periodic[i]
		if item.Durable || !c.memoryDue(i, item, now) {
			continue
		}
		c.lastPeriodic[i] = now
		due = append(due, item.Periodic)
	}
	return due
}

func (c *Client) memoryDue(i int, item parsedPeriodic, now time.Time) bool {
	switch {
	case item.RunOnStart && !c.ranStart[i]:
		c.ranStart[i] = true
		return true
	case item.Every > 0:
		return c.intervalDue(i, item.Every, now)
	default:
		return c.cronDue(i, item, now)
	}
}

func (c *Client) intervalDue(i int, every time.Duration, now time.Time) bool {
	last := c.lastPeriodic[i]
	if last.IsZero() {
		c.lastPeriodic[i] = now
		return false
	}
	return now.Sub(last) >= every
}

func (c *Client) cronDue(i int, item parsedPeriodic, now time.Time) bool {
	last := c.lastPeriodic[i]
	if last.IsZero() {
		c.lastPeriodic[i] = now
		return false
	}
	return !item.sched.Next(last).After(now)
}

func (c *Client) advanceDurables(ctx context.Context) error {
	for _, item := range c.periodicSnapshot() {
		if !item.Durable {
			continue
		}
		if err := c.advanceDurable(ctx, item); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) periodicSnapshot() []parsedPeriodic {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]parsedPeriodic, len(c.periodic))
	copy(out, c.periodic)
	return out
}

func (c *Client) keepsPeriodic(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, item := range c.periodic {
		if item.Durable && item.Name == name {
			return true
		}
	}
	return false
}

// AddPeriodic starts a schedule on this running client. The name is 1 to 127
// characters and unique on this client. A durable schedule is stored on the
// next leader pass of this client. Another process inserts it only when that
// process has the same schedule.
func (c *Client) AddPeriodic(item Periodic) error {
	if item.Name == "" || len(item.Name) >= 128 {
		return errors.New("cleat: periodic name length must be 1..127")
	}
	parsed, err := parseOnePeriodic(cronParser(), item)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, existing := range c.periodic {
		if existing.Name == item.Name {
			return fmt.Errorf("cleat: duplicate periodic name %q", item.Name)
		}
	}
	c.periodic = append(c.periodic, parsed)
	c.lastPeriodic = append(c.lastPeriodic, time.Time{})
	c.ranStart = append(c.ranStart, false)
	return nil
}

// RemovePeriodic stops a named schedule on this client and deletes its durable
// row. A different process that still has the schedule can insert that row again.
func (c *Client) RemovePeriodic(ctx context.Context, name string) error {
	if name == "" || len(name) >= 128 {
		return errors.New("cleat: periodic name length must be 1..127")
	}
	if !c.dropPeriodic(name) {
		return fmt.Errorf("cleat: unknown periodic name %q", name)
	}
	_, err := c.pool.Exec(ctx, `DELETE FROM cleat_periodic_schedule WHERE name = $1`, name)
	return err
}

func (c *Client) dropPeriodic(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := make([]parsedPeriodic, 0, len(c.periodic))
	last := make([]time.Time, 0, len(c.periodic))
	ran := make([]bool, 0, len(c.periodic))
	found := false
	for i, item := range c.periodic {
		if item.Name == name {
			found = true
			continue
		}
		next = append(next, item)
		last = append(last, c.lastPeriodic[i])
		ran = append(ran, c.ranStart[i])
	}
	if !found {
		return false
	}
	c.periodic = next
	c.lastPeriodic = last
	c.ranStart = ran
	return true
}

func (c *Client) advanceDurable(ctx context.Context, item parsedPeriodic) error {
	idle, err := c.durableIdle(ctx, item)
	if err != nil || idle {
		return err
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	return c.advanceDurableTx(ctx, tx, item)
}

func (c *Client) durableIdle(ctx context.Context, item parsedPeriodic) (bool, error) {
	var nextSeen time.Time
	var started bool
	err := c.pool.QueryRow(ctx, `
		SELECT next_run, run_on_start_done
		FROM cleat_periodic_schedule WHERE name = $1`, item.Name).Scan(&nextSeen, &started)
	if err == nil && nextSeen.After(c.now()) && (!item.RunOnStart || started) {
		return true, nil
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	return false, nil
}

func (c *Client) advanceDurableTx(ctx context.Context, tx pgx.Tx, item parsedPeriodic) error {
	var next time.Time
	var done bool
	err := tx.QueryRow(ctx, `
		SELECT next_run, run_on_start_done
		FROM cleat_periodic_schedule
		WHERE name = $1
		FOR UPDATE`, item.Name).Scan(&next, &done)
	now := c.now()
	if errors.Is(err, pgx.ErrNoRows) {
		return c.insertDurable(ctx, tx, item, now)
	}
	if err != nil {
		return err
	}
	return c.fireDurable(ctx, tx, item, next, done, now)
}

func (c *Client) insertDurable(ctx context.Context, tx pgx.Tx, item parsedPeriodic, now time.Time) error {
	if !c.keepsPeriodic(item.Name) {
		return nil
	}
	inserted, err := c.insertRunOnStart(ctx, tx, item)
	if err != nil {
		return err
	}
	every, cron := scheduleColumns(item)
	if _, err := tx.Exec(ctx, `
		INSERT INTO cleat_periodic_schedule (name, kind, queue, args, every_ns, cron, next_run, run_on_start_done, updated_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9)`,
		item.Name, item.Kind, scheduleQueue(item.Queue), nullableJSON(item.Args), every, cron, c.futureBoundary(item, now), inserted, now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (c *Client) insertRunOnStart(ctx context.Context, tx pgx.Tx, item parsedPeriodic) (bool, error) {
	if !item.RunOnStart {
		return false, nil
	}
	if _, err := c.InsertTx(ctx, tx, item.Kind, item.Args, &InsertOpts{Queue: item.Queue, Tags: item.Tags}); err != nil {
		return false, err
	}
	return true, nil
}

func scheduleColumns(item parsedPeriodic) (any, any) {
	if item.Every > 0 {
		return item.Every.Nanoseconds(), nil
	}
	return nil, item.Cron
}

func scheduleQueue(queue string) string {
	if queue == "" {
		return DefaultQueue
	}
	return queue
}

func (c *Client) fireDurable(ctx context.Context, tx pgx.Tx, item parsedPeriodic, next time.Time, done bool, now time.Time) error {
	if !c.keepsPeriodic(item.Name) {
		return nil
	}
	fire, done := durableFire(item, next, done, now)
	if !fire {
		return tx.Commit(ctx)
	}
	if _, err := c.InsertTx(ctx, tx, item.Kind, item.Args, &InsertOpts{Queue: item.Queue, Tags: item.Tags}); err != nil {
		return err
	}
	if !next.After(now) {
		next = c.futureBoundary(item, now)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE cleat_periodic_schedule
		SET next_run = $2, run_on_start_done = $3, updated_at = $4
		WHERE name = $1`, item.Name, next, done, now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func durableFire(item parsedPeriodic, next time.Time, done bool, now time.Time) (bool, bool) {
	if item.RunOnStart && !done {
		return true, true
	}
	if !next.After(now) {
		return true, done
	}
	return false, done
}

func (c *Client) futureBoundary(item parsedPeriodic, now time.Time) time.Time {
	if item.Every > 0 {
		return now.Add(item.Every).UTC().Truncate(time.Microsecond)
	}
	return item.sched.Next(now).UTC().Truncate(time.Microsecond)
}

func nullableJSON(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

func (c *Client) insertPeriodic(ctx context.Context, item Periodic) error {
	_, err := c.Insert(ctx, item.Kind, item.Args, &InsertOpts{Queue: item.Queue, Tags: item.Tags})
	return err
}

func (c *Client) isLeader() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A leader that could not renew in time stops acting as one, even before
	// its next election attempt notices.
	return c.leader && (!c.cfg.dbClock || time.Now().Before(c.leaseUntil))
}

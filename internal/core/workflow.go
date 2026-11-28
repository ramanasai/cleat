package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// WorkflowTask is one node in a workflow. It stays pending until every
// dependency has completed, its schedule has passed, and its signal has arrived.
type WorkflowTask struct {
	Name        string
	Kind        string
	Args        []byte
	Queue       string
	DependsOn   []string
	WaitSignal  string
	ScheduledAt time.Time
	// MaxAttempts overrides the default attempt limit for this task. Zero keeps the default.
	MaxAttempts int
	// Timeout is how long the task may stay eligible before it is discarded.
	// Zero means the task has no deadline. The clock starts when the task becomes eligible.
	Timeout time.Duration
	// Tags labels the task. At most 16 tags, each 1..127 characters, with no duplicates.
	Tags []string
	// AfterFailed names tasks that must be cancelled or discarded before this task runs.
	// A dependency that is cancelled or discarded cancels tasks that wait on its success,
	// and releases tasks that name it here.
	AfterFailed []string
}

// Workflow is a set of tasks inserted together.
type Workflow struct {
	ID int64
}

// InsertWorkflow stores a directed set of tasks. A task with no remaining
// waits is eligible immediately. A cancelled or discarded dependency cancels
// tasks that require its success, and releases tasks that name it in AfterFailed.
func (c *Client) InsertWorkflow(ctx context.Context, tasks []WorkflowTask) (*Workflow, error) {
	if err := validateWorkflow(tasks); err != nil {
		return nil, err
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO cleat_workflow DEFAULT VALUES RETURNING id`).Scan(&id); err != nil {
		return nil, err
	}
	for _, task := range tasks {
		opts := &InsertOpts{
			Queue:       task.Queue,
			Tags:        task.Tags,
			ScheduledAt: task.ScheduledAt,
			MaxAttempts: task.MaxAttempts,
			Hold:        true,
			workflowID:  id,
			taskName:    task.Name,
			dependsOn:   append([]string(nil), task.DependsOn...),
			waitSignal:  task.WaitSignal,
			afterFailed: append([]string(nil), task.AfterFailed...),
			timeout:     task.Timeout,
		}
		if _, err := c.InsertTx(ctx, tx, task.Kind, task.Args, opts); err != nil {
			return nil, err
		}
	}
	if err := c.reconcileWorkflow(ctx, tx, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	c.poke()
	return &Workflow{ID: id}, nil
}

// Signal records a named event and releases workflow tasks waiting on it.
func (c *Client) Signal(ctx context.Context, workflowID int64, name string, payload []byte) error {
	if workflowID == 0 || name == "" {
		return errors.New("cleat: workflow signal needs an id and a name")
	}
	var raw any
	if len(payload) > 0 {
		if !json.Valid(payload) {
			return errors.New("cleat: signal payload is not valid JSON")
		}
		raw = string(payload)
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var known bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM cleat_workflow WHERE id = $1)`, workflowID).Scan(&known); err != nil {
		return err
	}
	if !known {
		return fmt.Errorf("cleat: workflow %d not found", workflowID)
	}
	if raw == nil {
		_, err = tx.Exec(ctx, `
			INSERT INTO cleat_signal (workflow_id, name) VALUES ($1, $2)
			ON CONFLICT DO NOTHING`, workflowID, name)
	} else {
		_, err = tx.Exec(ctx, `
			INSERT INTO cleat_signal (workflow_id, name, payload) VALUES ($1, $2, $3::jsonb)
			ON CONFLICT DO NOTHING`, workflowID, name, raw)
	}
	if err != nil {
		return err
	}
	if err := c.reconcileWorkflow(ctx, tx, workflowID); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}

func validateWorkflow(tasks []WorkflowTask) error {
	if len(tasks) == 0 {
		return errors.New("cleat: workflow has no tasks")
	}
	byName, err := workflowNames(tasks)
	if err != nil {
		return err
	}
	if err := workflowEdges(byName, tasks); err != nil {
		return err
	}
	return workflowCycles(byName)
}

func workflowNames(tasks []WorkflowTask) (map[string]WorkflowTask, error) {
	byName := make(map[string]WorkflowTask, len(tasks))
	for _, task := range tasks {
		if err := workflowTaskID(task); err != nil {
			return nil, err
		}
		if _, ok := byName[task.Name]; ok {
			return nil, fmt.Errorf("cleat: duplicate workflow task %q", task.Name)
		}
		byName[task.Name] = task
	}
	return byName, nil
}

func workflowTaskID(task WorkflowTask) error {
	if task.Name == "" || len(task.Name) >= 128 {
		return errors.New("cleat: workflow task name length must be 1..127")
	}
	if task.Kind == "" {
		return fmt.Errorf("cleat: workflow task %q needs a kind", task.Name)
	}
	return nil
}

func workflowEdges(byName map[string]WorkflowTask, tasks []WorkflowTask) error {
	for _, task := range tasks {
		if err := workflowTaskLimits(task); err != nil {
			return err
		}
		if err := workflowDeps(byName, task); err != nil {
			return err
		}
	}
	return nil
}

func workflowTaskLimits(task WorkflowTask) error {
	if task.Timeout < 0 {
		return fmt.Errorf("cleat: workflow task %q has a negative timeout", task.Name)
	}
	if task.MaxAttempts < 0 {
		return fmt.Errorf("cleat: workflow task %q has a negative attempt limit", task.Name)
	}
	return nil
}

func workflowDeps(byName map[string]WorkflowTask, task WorkflowTask) error {
	seen, err := successDeps(byName, task)
	if err != nil {
		return err
	}
	return failureDeps(byName, task, seen)
}

func successDeps(byName map[string]WorkflowTask, task WorkflowTask) (map[string]struct{}, error) {
	seen := map[string]struct{}{}
	for _, dep := range task.DependsOn {
		if _, ok := byName[dep]; !ok {
			return nil, fmt.Errorf("cleat: workflow task %q depends on unknown task %q", task.Name, dep)
		}
		seen[dep] = struct{}{}
	}
	return seen, nil
}

func failureDeps(byName map[string]WorkflowTask, task WorkflowTask, seen map[string]struct{}) error {
	for _, dep := range task.AfterFailed {
		if _, ok := byName[dep]; !ok {
			return fmt.Errorf("cleat: workflow task %q waits on unknown failed task %q", task.Name, dep)
		}
		if _, ok := seen[dep]; ok {
			return fmt.Errorf("cleat: workflow task %q names %q as both a success and a failure dependency", task.Name, dep)
		}
	}
	return nil
}

func workflowCycles(byName map[string]WorkflowTask) error {
	color := map[string]int{}
	for name := range byName {
		if err := visitWorkflow(byName, color, name); err != nil {
			return err
		}
	}
	return nil
}

func visitWorkflow(byName map[string]WorkflowTask, color map[string]int, name string) error {
	switch color[name] {
	case 1:
		return fmt.Errorf("cleat: workflow cycle at %q", name)
	case 2:
		return nil
	}
	color[name] = 1
	task := byName[name]
	for _, dep := range append(append([]string{}, task.DependsOn...), task.AfterFailed...) {
		if err := visitWorkflow(byName, color, dep); err != nil {
			return err
		}
	}
	color[name] = 2
	return nil
}

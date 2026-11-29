// Package schema applies the database migrations for the job queue.
package schema

import (
	"context"
	"embed"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var files embed.FS

type migration struct {
	version int
	file    string
}

var migrations = []migration{
	{version: 1, file: "001_core.sql"},
	{version: 2, file: "002_protection.sql"},
	{version: 3, file: "003_orchestration.sql"},
	{version: 4, file: "004_workflow.sql"},
	{version: 5, file: "005_task_index.sql"},
	{version: 6, file: "006_tags.sql"},
	{version: 7, file: "007_hot_path_indexes.sql"},
	{version: 8, file: "008_rule_source.sql"},
	{version: 9, file: "009_open_gate_indexes.sql"},
	{version: 10, file: "010_queue_rescue_after.sql"},
}

// Migrate applies each version in its own transaction. A second call is a no-op.
// Tables are created in the first schema on the connection's search_path, and
// concurrent calls from several processes wait on an advisory lock.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	for _, m := range migrations {
		if err := apply(ctx, pool, m); err != nil {
			return err
		}
	}
	return nil
}

func apply(ctx context.Context, pool *pgxpool.Pool, m migration) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// Serialize migrations across processes. The lock is released when this
	// transaction ends, so a second process waits and then sees the version applied.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('cleat_migrate'))`); err != nil {
		return fmt.Errorf("cleat: lock migrations: %w", err)
	}
	done, err := applied(ctx, tx, m.version)
	if err != nil {
		return err
	}
	if done {
		return tx.Commit(ctx)
	}
	script, err := files.ReadFile(m.file)
	if err != nil {
		return err
	}
	for _, stmt := range statements(string(script)) {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("cleat: migration %d: %w", m.version, err)
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO cleat_migration (version) VALUES ($1)`, m.version); err != nil {
		return fmt.Errorf("cleat: record migration %d: %w", m.version, err)
	}
	return tx.Commit(ctx)
}

func applied(ctx context.Context, tx pgx.Tx, version int) (bool, error) {
	var reg *string
	// Resolve through search_path, the same way the migration scripts create their tables.
	if err := tx.QueryRow(ctx, `SELECT to_regclass('cleat_migration')`).Scan(&reg); err != nil {
		return false, err
	}
	if reg == nil {
		return false, nil
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM cleat_migration WHERE version = $1`, version).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

func statements(script string) []string {
	var out []string
	var b strings.Builder
	for _, line := range strings.Split(script, "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "--") || trim == "" {
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
		if strings.HasSuffix(trim, ";") {
			out = append(out, strings.TrimSpace(b.String()))
			b.Reset()
		}
	}
	if tail := strings.TrimSpace(b.String()); tail != "" {
		out = append(out, tail)
	}
	return out
}

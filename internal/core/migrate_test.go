package core

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrate installs into the schema on search_path, even when public already
// has an install, and several processes may run it at the same time.
func TestMigrateIntoAnotherSchemaConcurrently(t *testing.T) {
	ctx := context.Background()
	const name = "cleat_migrate_alt"
	if _, err := testPool.Exec(ctx, `DROP SCHEMA IF EXISTS `+name+` CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `CREATE SCHEMA `+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(context.Background(), `DROP SCHEMA IF EXISTS `+name+` CASCADE`) })

	cfg := testPool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- Migrate(ctx, pool)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent migrate: %v", err)
		}
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("repeat migrate: %v", err)
	}
	var versions int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM `+name+`.cleat_migration`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	var job *string
	if err := testPool.QueryRow(ctx, `SELECT to_regclass('`+name+`.cleat_job')::text`).Scan(&job); err != nil {
		t.Fatal(err)
	}
	if versions != 10 || job == nil {
		t.Fatalf("versions %d, cleat_job %v", versions, job)
	}
}

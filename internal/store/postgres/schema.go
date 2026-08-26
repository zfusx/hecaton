package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"

	"github.com/zfusx/hecaton/internal/store"
)

const (
	SchemaVersion    int64 = 1
	SchemaName             = "queue_store"
	DefaultQueueName       = "default"
)

// Migration is an operator-applied, reversible database change. Hecaton never
// applies migrations as part of gateway or worker startup.
type Migration struct {
	Version int64
	Name    string
	Up      string
	Down    string
}

var (
	//go:embed migrations/0001_queue_store.up.sql
	initialUp string

	//go:embed migrations/0001_queue_store.down.sql
	initialDown string
)

// Migrations returns the ordered migration artifacts for external tooling.
func Migrations() []Migration {
	return []Migration{{
		Version: SchemaVersion,
		Name:    SchemaName,
		Up:      initialUp,
		Down:    initialDown,
	}}
}

// VerifySchema performs the read-only compatibility checks required before a
// PostgreSQL QueueStore can become ready. It deliberately does not repair or
// migrate an incompatible database.
func VerifySchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("%w: nil database handle", store.ErrBackendUnavailable)
	}
	if err := db.PingContext(ctx); err != nil {
		return classifyDatabaseError(ctx, "ping", err)
	}

	var migrationsRelation, countersRelation string
	err := db.QueryRowContext(ctx, `
SELECT
    COALESCE(to_regclass('hecaton.schema_migrations')::text, ''),
    COALESCE(to_regclass('hecaton.queue_counters')::text, '')
`).Scan(&migrationsRelation, &countersRelation)
	if err != nil {
		return classifyDatabaseError(ctx, "inspect relations", err)
	}
	if migrationsRelation == "" || countersRelation == "" {
		return fmt.Errorf("%w: required relations are absent", store.ErrSchemaIncompatible)
	}

	var version int64
	var name string
	err = db.QueryRowContext(ctx, `
SELECT version, name
FROM hecaton.schema_migrations
ORDER BY version DESC
LIMIT 1
`).Scan(&version, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: schema version is absent", store.ErrSchemaIncompatible)
	}
	if err != nil {
		return classifyDatabaseError(ctx, "read schema version", err)
	}
	if version != SchemaVersion || name != SchemaName {
		return fmt.Errorf(
			"%w: have %s version %d, require %s version %d",
			store.ErrSchemaIncompatible,
			name,
			version,
			SchemaName,
			SchemaVersion,
		)
	}

	var waiting, leased, retryWait, dead int64
	err = db.QueryRowContext(ctx, `
SELECT waiting, leased, retry_wait, dead
FROM hecaton.queue_counters
WHERE queue_name = $1
`, DefaultQueueName).Scan(&waiting, &leased, &retryWait, &dead)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: default queue counter is absent", store.ErrSchemaIncompatible)
	}
	if err != nil {
		return classifyDatabaseError(ctx, "read default queue counter", err)
	}
	if waiting < 0 || leased < 0 || retryWait < 0 || dead < 0 {
		return fmt.Errorf("%w: default queue counter is negative", store.ErrSchemaIncompatible)
	}

	return nil
}

func classifyDatabaseError(ctx context.Context, operation string, _ error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return fmt.Errorf("%w: %s failed", store.ErrBackendUnavailable, operation)
}

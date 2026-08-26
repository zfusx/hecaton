package postgres_test

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestInitialMigrationContract(t *testing.T) {
	up := readMigration(t, "migrations/0001_queue_store.up.sql")
	down := readMigration(t, "migrations/0001_queue_store.down.sql")

	for name, sql := range map[string]string{"up": up, "down": down} {
		if !strings.HasPrefix(sql, "BEGIN;\n") || !strings.HasSuffix(strings.TrimSpace(sql), "COMMIT;") {
			t.Errorf("%s migration must be one explicit transaction", name)
		}
		upper := strings.ToUpper(sql)
		for _, forbidden := range []string{"CASCADE", "CREATE EXTENSION", "IF NOT EXISTS", "IF EXISTS"} {
			if strings.Contains(upper, forbidden) {
				t.Errorf("%s migration contains fail-open or broad operation %q", name, forbidden)
			}
		}
	}

	required := []string{
		"CREATE SCHEMA hecaton",
		"CREATE TABLE hecaton.schema_migrations",
		"CREATE TABLE hecaton.jobs",
		"CREATE TABLE hecaton.queue_counters",
		"CREATE TABLE hecaton.queue_entries",
		"CREATE TABLE hecaton.attempts",
		"CREATE TABLE hecaton.events",
		"CREATE TABLE hecaton.dead_letters",
		"queue_state IN ('available', 'leased', 'retry_wait', 'done', 'dead')",
		"lease_generation bigint NOT NULL",
		"final_lease_expires_at timestamptz",
		"(finished_at IS NULL) = (final_lease_expires_at IS NULL)",
		"attempt integer CHECK (attempt > 0)",
		"lease_generation bigint CHECK (lease_generation > 0)",
		"(attempt IS NULL) = (lease_generation IS NULL)",
		"PRIMARY KEY (job_id, sequence)",
		"queue_entries_claim_idx",
		"queue_entries_expiry_idx",
		"clock_timestamp()",
		"VALUES (1, 'queue_store', clock_timestamp())",
	}
	eventsStart := strings.Index(up, "CREATE TABLE hecaton.events")
	eventsEnd := strings.Index(up, "CREATE TABLE hecaton.dead_letters")
	if eventsStart < 0 || eventsEnd <= eventsStart {
		t.Fatal("events table bounds are absent")
	}
	eventsTable := up[eventsStart:eventsEnd]
	if strings.Contains(eventsTable, "attempt integer NOT NULL") ||
		strings.Contains(eventsTable, "lease_generation bigint NOT NULL") {
		t.Error("control-plane events must permit paired null attempt/generation audit")
	}
	for _, fragment := range required {
		if !strings.Contains(up, fragment) {
			t.Errorf("up migration missing %q", fragment)
		}
	}

	created := tableNames(regexp.MustCompile(`CREATE TABLE hecaton\.([a-z_]+)`).FindAllStringSubmatch(up, -1))
	dropped := tableNames(regexp.MustCompile(`DROP TABLE hecaton\.([a-z_]+)`).FindAllStringSubmatch(down, -1))
	slices.Sort(created)
	slices.Sort(dropped)
	if !slices.Equal(created, dropped) {
		t.Fatalf("rollback tables %v do not match created tables %v", dropped, created)
	}
	if strings.Count(up, "INSERT INTO hecaton.schema_migrations") != 1 {
		t.Error("up migration must record exactly one schema version")
	}
	if strings.Count(down, "DROP SCHEMA hecaton;") != 1 {
		t.Error("down migration must remove exactly the owned schema without CASCADE")
	}
}

func readMigration(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func tableNames(matches [][]string) []string {
	names := make([]string, 0, len(matches))
	for _, match := range matches {
		names = append(names, match[1])
	}
	return names
}

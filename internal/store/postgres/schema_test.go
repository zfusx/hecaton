package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/store"
)

func TestMigrationsExposeReversibleInitialSchema(t *testing.T) {
	migrations := Migrations()
	if len(migrations) != 1 {
		t.Fatalf("migration count = %d, want 1", len(migrations))
	}
	migration := migrations[0]
	if migration.Version != SchemaVersion || migration.Name != SchemaName {
		t.Fatalf("migration identity = %s/%d", migration.Name, migration.Version)
	}
	if !strings.Contains(migration.Up, "CREATE SCHEMA hecaton") {
		t.Error("up migration is not embedded")
	}
	if !strings.Contains(migration.Down, "DROP SCHEMA hecaton") {
		t.Error("down migration is not embedded")
	}
}

func TestVerifySchemaCompatible(t *testing.T) {
	script := compatibleScript()
	db := sql.OpenDB(scriptConnector{script: script})
	t.Cleanup(func() { _ = db.Close() })

	if err := VerifySchema(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if queries := script.Queries(); len(queries) != 3 {
		t.Fatalf("query count = %d, want 3", len(queries))
	}
}

func TestVerifySchemaRejectsIncompatibleState(t *testing.T) {
	tests := map[string]func(*databaseScript){
		"missing relation": func(script *databaseScript) {
			script.relations = [][]driver.Value{{"", "hecaton.queue_counters"}}
		},
		"missing version": func(script *databaseScript) {
			script.migration = nil
		},
		"wrong version": func(script *databaseScript) {
			script.migration = [][]driver.Value{{int64(2), SchemaName}}
		},
		"wrong name": func(script *databaseScript) {
			script.migration = [][]driver.Value{{SchemaVersion, "other"}}
		},
		"missing counter": func(script *databaseScript) {
			script.counter = nil
		},
		"negative counter": func(script *databaseScript) {
			script.counter = [][]driver.Value{{int64(-1), int64(0), int64(0), int64(0)}}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			mutate(script)
			db := sql.OpenDB(scriptConnector{script: script})
			t.Cleanup(func() { _ = db.Close() })

			err := VerifySchema(context.Background(), db)
			if !errors.Is(err, store.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
		})
	}
}

func TestVerifySchemaClassifiesBackendFailure(t *testing.T) {
	tests := map[string]func(*databaseScript){
		"ping": func(script *databaseScript) {
			script.pingErr = errors.New("offline")
		},
		"query": func(script *databaseScript) {
			script.relationsErr = errors.New("connection reset")
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			mutate(script)
			db := sql.OpenDB(scriptConnector{script: script})
			t.Cleanup(func() { _ = db.Close() })

			err := VerifySchema(context.Background(), db)
			if !errors.Is(err, store.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}
}

func TestVerifySchemaPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db := sql.OpenDB(scriptConnector{script: compatibleScript()})
	t.Cleanup(func() { _ = db.Close() })

	if err := VerifySchema(ctx, db); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

type databaseScript struct {
	mu                     sync.Mutex
	pingErr                error
	beginErr               error
	commitErr              error
	rollbackErr            error
	relationsErr           error
	jobErr                 error
	eventsErr              error
	statsErr               error
	claimErr               error
	recoveryErr            error
	claimJobErr            error
	confirmationErr        error
	heartbeatClockErr      error
	leaseStateErr          error
	heartbeatErr           error
	eventLeaseErr          error
	eventInsertErr         error
	eventCountErr          error
	eventConfirmErr        error
	completionLeaseErr     error
	completionCounterErr   error
	completionMutationErr  error
	completionEvidenceErr  error
	failureLeaseErr        error
	failureCounterErr      error
	retryMutationErr       error
	terminalMutationErr    error
	retryEvidenceErr       error
	terminalEvidenceErr    error
	cancellationLeaseErr   error
	cancellationCounterErr error
	cancelRequestErr       error
	cancelWaitingErr       error
	cancelConfirmErr       error
	cancelEvidenceErr      error
	counterErr             error
	jobInsertErr           error
	entryErr               error
	updateErr              error
	claimEntryErr          error
	attemptErr             error
	claimCounterErr        error
	relations              [][]driver.Value
	migration              [][]driver.Value
	counter                [][]driver.Value
	lockedCounter          [][]driver.Value
	job                    [][]driver.Value
	idempotencyJobs        [][][]driver.Value
	idempotencyRead        int
	events                 [][]driver.Value
	stats                  [][]driver.Value
	claimCandidates        [][]driver.Value
	recoveryCandidates     [][]driver.Value
	claimJobs              [][][]driver.Value
	claimJobRead           int
	confirmations          [][][]driver.Value
	confirmationRead       int
	heartbeatClock         [][]driver.Value
	leaseStates            [][][]driver.Value
	leaseStateRead         int
	eventLeases            [][][]driver.Value
	eventLeaseRead         int
	eventConfirmations     [][][]driver.Value
	eventConfirmationRead  int
	completionLeases       [][][]driver.Value
	completionLeaseRead    int
	completionCounter      [][]driver.Value
	completionMutations    [][][]driver.Value
	completionMutationRead int
	completionEvidence     [][][]driver.Value
	completionEvidenceRead int
	failureLeases          [][][]driver.Value
	failureLeaseRead       int
	failureCounter         [][]driver.Value
	retryMutations         [][][]driver.Value
	retryMutationRead      int
	terminalMutations      [][][]driver.Value
	terminalMutationRead   int
	retryEvidence          [][][]driver.Value
	retryEvidenceRead      int
	terminalEvidence       [][][]driver.Value
	terminalEvidenceRead   int
	cancellationLeases     [][][]driver.Value
	cancellationLeaseRead  int
	cancellationCounter    [][]driver.Value
	cancelRequests         [][][]driver.Value
	cancelRequestRead      int
	cancelWaiting          [][][]driver.Value
	cancelWaitingRead      int
	cancelConfirmations    [][][]driver.Value
	cancelConfirmationRead int
	cancelEvidence         [][][]driver.Value
	cancelEvidenceRead     int
	jobInsertRows          int64
	entryRows              int64
	updateRows             int64
	claimEntryRows         int64
	attemptRows            int64
	claimCounterRows       int64
	heartbeatRows          int64
	eventInsertRows        int64
	eventCountRows         int64
	queries                []string
	executions             []string
	transactions           []string
}

func compatibleScript() *databaseScript {
	return &databaseScript{
		relations:           [][]driver.Value{{"hecaton.schema_migrations", "hecaton.queue_counters"}},
		migration:           [][]driver.Value{{SchemaVersion, SchemaName}},
		counter:             [][]driver.Value{{int64(0), int64(0), int64(0), int64(0)}},
		lockedCounter:       [][]driver.Value{{int64(0), time.Date(2026, 8, 25, 14, 0, 0, 0, time.UTC)}},
		jobInsertRows:       1,
		entryRows:           1,
		updateRows:          1,
		claimEntryRows:      1,
		attemptRows:         1,
		claimCounterRows:    1,
		heartbeatRows:       1,
		eventInsertRows:     1,
		eventCountRows:      1,
		completionCounter:   [][]driver.Value{{int64(1)}},
		failureCounter:      [][]driver.Value{{int64(0), int64(1), int64(0), int64(0)}},
		cancellationCounter: [][]driver.Value{{int64(1), int64(0), int64(0), int64(0)}},
	}
}

func (script *databaseScript) Queries() []string {
	script.mu.Lock()
	defer script.mu.Unlock()
	return append([]string(nil), script.queries...)
}

func (script *databaseScript) Executions() []string {
	script.mu.Lock()
	defer script.mu.Unlock()
	return append([]string(nil), script.executions...)
}

func (script *databaseScript) Transactions() []string {
	script.mu.Lock()
	defer script.mu.Unlock()
	return append([]string(nil), script.transactions...)
}

type scriptConnector struct {
	script *databaseScript
}

func (connector scriptConnector) Connect(context.Context) (driver.Conn, error) {
	return &scriptConn{script: connector.script}, nil
}

func (connector scriptConnector) Driver() driver.Driver {
	return scriptDriver{}
}

type scriptDriver struct{}

func (scriptDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type scriptConn struct {
	script *databaseScript
}

func (conn *scriptConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is unsupported")
}

func (conn *scriptConn) Close() error { return nil }

func (conn *scriptConn) Begin() (driver.Tx, error) {
	return conn.BeginTx(context.Background(), driver.TxOptions{})
}

func (conn *scriptConn) BeginTx(_ context.Context, options driver.TxOptions) (driver.Tx, error) {
	conn.script.mu.Lock()
	defer conn.script.mu.Unlock()
	if conn.script.beginErr != nil {
		return nil, conn.script.beginErr
	}
	if options.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		return nil, fmt.Errorf("isolation = %d, want read committed", options.Isolation)
	}
	conn.script.transactions = append(conn.script.transactions, "begin")
	return &scriptTx{script: conn.script}, nil
}

func (conn *scriptConn) Ping(context.Context) error {
	return conn.script.pingErr
}

func (conn *scriptConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	conn.script.mu.Lock()
	defer conn.script.mu.Unlock()
	conn.script.queries = append(conn.script.queries, query)

	switch {
	case strings.Contains(query, "to_regclass"):
		if conn.script.relationsErr != nil {
			return nil, conn.script.relationsErr
		}
		return &scriptRows{columns: []string{"migrations", "counters"}, values: conn.script.relations}, nil
	case strings.Contains(query, "SELECT waiting, clock_timestamp()"):
		if conn.script.counterErr != nil {
			return nil, conn.script.counterErr
		}
		return &scriptRows{columns: []string{"waiting", "backend_now"}, values: conn.script.lockedCounter}, nil
	case strings.Contains(query, "WHERE idempotency_key"):
		if conn.script.jobErr != nil {
			return nil, conn.script.jobErr
		}
		values := conn.script.job
		if conn.script.idempotencyRead < len(conn.script.idempotencyJobs) {
			values = conn.script.idempotencyJobs[conn.script.idempotencyRead]
			conn.script.idempotencyRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "renewed_expires_at"):
		if conn.script.heartbeatClockErr != nil {
			return nil, conn.script.heartbeatClockErr
		}
		return &scriptRows{columns: []string{"backend_now", "renewed_expires_at"}, values: conn.script.heartbeatClock}, nil
	case strings.Contains(query, "WITH cancellation_clock AS MATERIALIZED"):
		if conn.script.cancellationLeaseErr != nil {
			return nil, conn.script.cancellationLeaseErr
		}
		var values [][]driver.Value
		if conn.script.cancellationLeaseRead < len(conn.script.cancellationLeases) {
			values = conn.script.cancellationLeases[conn.script.cancellationLeaseRead]
			conn.script.cancellationLeaseRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "max_attempts", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "final_lease_expires_at", "status", "event_count", "backend_now"}, values: values}, nil
	case strings.Contains(query, "WITH recovery_clock AS MATERIALIZED"):
		if conn.script.recoveryErr != nil {
			return nil, conn.script.recoveryErr
		}
		return &scriptRows{columns: []string{"job_id", "queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "max_attempts", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "final_lease_expires_at", "status", "event_count", "backend_now"}, values: conn.script.recoveryCandidates}, nil
	case strings.Contains(query, "cancellation_counter"):
		if conn.script.cancellationCounterErr != nil {
			return nil, conn.script.cancellationCounterErr
		}
		return &scriptRows{columns: []string{"waiting", "leased", "retry_wait", "dead"}, values: conn.script.cancellationCounter}, nil
	case strings.Contains(query, "WITH requested_cancellation AS"):
		if conn.script.cancelRequestErr != nil {
			return nil, conn.script.cancelRequestErr
		}
		var values [][]driver.Value
		if conn.script.cancelRequestRead < len(conn.script.cancelRequests) {
			values = conn.script.cancelRequests[conn.script.cancelRequestRead]
			conn.script.cancelRequestRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "WITH waiting_cancellation AS MATERIALIZED"):
		if conn.script.cancelWaitingErr != nil {
			return nil, conn.script.cancelWaitingErr
		}
		var values [][]driver.Value
		if conn.script.cancelWaitingRead < len(conn.script.cancelWaiting) {
			values = conn.script.cancelWaiting[conn.script.cancelWaitingRead]
			conn.script.cancelWaitingRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "entries.cancel_requested_at = $5"):
		if conn.script.cancelConfirmErr != nil {
			return nil, conn.script.cancelConfirmErr
		}
		var values [][]driver.Value
		if conn.script.cancelConfirmationRead < len(conn.script.cancelConfirmations) {
			values = conn.script.cancelConfirmations[conn.script.cancelConfirmationRead]
			conn.script.cancelConfirmationRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "cancellation_data_matches"):
		if conn.script.cancelEvidenceErr != nil {
			return nil, conn.script.cancelEvidenceErr
		}
		var values [][]driver.Value
		if conn.script.cancelEvidenceRead < len(conn.script.cancelEvidence) {
			values = conn.script.cancelEvidence[conn.script.cancelEvidenceRead]
			conn.script.cancelEvidenceRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count", "queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "last_failure_code", "sequence", "event_type", "cancellation_data_matches", "event_attempt", "event_generation", "event_created_at"}, values: values}, nil
	case strings.Contains(query, "WITH failure_clock AS MATERIALIZED"):
		if conn.script.failureLeaseErr != nil {
			return nil, conn.script.failureLeaseErr
		}
		var values [][]driver.Value
		if conn.script.failureLeaseRead < len(conn.script.failureLeases) {
			values = conn.script.failureLeases[conn.script.failureLeaseRead]
			conn.script.failureLeaseRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "max_attempts", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "final_lease_expires_at", "status", "event_count", "backend_now"}, values: values}, nil
	case strings.Contains(query, "SELECT waiting, leased, retry_wait, dead") && strings.Contains(query, "FOR UPDATE"):
		if conn.script.failureCounterErr != nil {
			return nil, conn.script.failureCounterErr
		}
		return &scriptRows{columns: []string{"waiting", "leased", "retry_wait", "dead"}, values: conn.script.failureCounter}, nil
	case strings.Contains(query, "WITH retry_lease AS MATERIALIZED"):
		if conn.script.retryMutationErr != nil {
			return nil, conn.script.retryMutationErr
		}
		var values [][]driver.Value
		if conn.script.retryMutationRead < len(conn.script.retryMutations) {
			values = conn.script.retryMutations[conn.script.retryMutationRead]
			conn.script.retryMutationRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "WITH terminal_lease AS MATERIALIZED"):
		if conn.script.terminalMutationErr != nil {
			return nil, conn.script.terminalMutationErr
		}
		var values [][]driver.Value
		if conn.script.terminalMutationRead < len(conn.script.terminalMutations) {
			values = conn.script.terminalMutations[conn.script.terminalMutationRead]
			conn.script.terminalMutationRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "entries.available_at, entries.last_failure_code"):
		if conn.script.retryEvidenceErr != nil {
			return nil, conn.script.retryEvidenceErr
		}
		var values [][]driver.Value
		if conn.script.retryEvidenceRead < len(conn.script.retryEvidence) {
			values = conn.script.retryEvidence[conn.script.retryEvidenceRead]
			conn.script.retryEvidenceRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count", "queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "available_at", "last_failure_code", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "attempt_failure_code", "final_lease_expires_at"}, values: values}, nil
	case strings.Contains(query, "jsonb_build_object('status', jobs.status)"):
		if conn.script.terminalEvidenceErr != nil {
			return nil, conn.script.terminalEvidenceErr
		}
		var values [][]driver.Value
		if conn.script.terminalEvidenceRead < len(conn.script.terminalEvidence) {
			values = conn.script.terminalEvidence[conn.script.terminalEvidenceRead]
			conn.script.terminalEvidenceRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count", "queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "last_failure_code", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "attempt_failure_code", "final_lease_expires_at", "sequence", "event_type", "terminal_data_matches", "event_attempt", "event_generation", "event_created_at", "dead_generation", "dead_attempt", "dead_class", "dead_code", "dead_message", "dead_at"}, values: values}, nil
	case strings.Contains(query, "attempts.final_lease_expires_at") && strings.Contains(query, "FOR UPDATE OF entries, jobs"):
		if conn.script.completionLeaseErr != nil {
			return nil, conn.script.completionLeaseErr
		}
		var values [][]driver.Value
		if conn.script.completionLeaseRead < len(conn.script.completionLeases) {
			values = conn.script.completionLeases[conn.script.completionLeaseRead]
			conn.script.completionLeaseRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "final_lease_expires_at", "status", "event_count", "backend_now"}, values: values}, nil
	case strings.Contains(query, "SELECT leased") && strings.Contains(query, "FOR UPDATE"):
		if conn.script.completionCounterErr != nil {
			return nil, conn.script.completionCounterErr
		}
		return &scriptRows{columns: []string{"leased"}, values: conn.script.completionCounter}, nil
	case strings.Contains(query, "WITH authoritative_lease AS MATERIALIZED"):
		if conn.script.completionMutationErr != nil {
			return nil, conn.script.completionMutationErr
		}
		var values [][]driver.Value
		if conn.script.completionMutationRead < len(conn.script.completionMutations) {
			values = conn.script.completionMutations[conn.script.completionMutationRead]
			conn.script.completionMutationRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "terminal_data_matches"):
		if conn.script.completionEvidenceErr != nil {
			return nil, conn.script.completionEvidenceErr
		}
		var values [][]driver.Value
		if conn.script.completionEvidenceRead < len(conn.script.completionEvidence) {
			values = conn.script.completionEvidence[conn.script.completionEvidenceRead]
			conn.script.completionEvidenceRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count", "queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "final_lease_expires_at", "sequence", "event_type", "terminal_data_matches", "event_attempt", "event_generation", "event_created_at"}, values: values}, nil
	case strings.Contains(query, "FOR UPDATE OF entries, jobs"):
		if conn.script.eventLeaseErr != nil {
			return nil, conn.script.eventLeaseErr
		}
		var values [][]driver.Value
		if conn.script.eventLeaseRead < len(conn.script.eventLeases) {
			values = conn.script.eventLeases[conn.script.eventLeaseRead]
			conn.script.eventLeaseRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "attempt", "attempt_generation", "attempt_owner", "attempt_finished_at", "attempt_outcome", "status", "event_count", "backend_now"}, values: values}, nil
	case strings.Contains(query, "events.event_data = $3::jsonb"):
		if conn.script.eventConfirmErr != nil {
			return nil, conn.script.eventConfirmErr
		}
		var values [][]driver.Value
		if conn.script.eventConfirmationRead < len(conn.script.eventConfirmations) {
			values = conn.script.eventConfirmations[conn.script.eventConfirmationRead]
			conn.script.eventConfirmationRead++
		}
		return &scriptRows{columns: []string{"event_type", "data_matches", "attempt", "lease_generation", "lease_owner", "created_at", "event_count"}, values: values}, nil
	case strings.Contains(query, "WITH operation_clock AS MATERIALIZED"):
		if conn.script.claimErr != nil {
			return nil, conn.script.claimErr
		}
		return &scriptRows{columns: []string{"backend_now", "lease_expires_at", "job_id", "queue_state", "attempt", "lease_generation"}, values: conn.script.claimCandidates}, nil
	case strings.Contains(query, "UPDATE hecaton.jobs"):
		if conn.script.claimJobErr != nil {
			return nil, conn.script.claimJobErr
		}
		var values [][]driver.Value
		if conn.script.claimJobRead < len(conn.script.claimJobs) {
			values = conn.script.claimJobs[conn.script.claimJobRead]
			conn.script.claimJobRead++
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: values}, nil
	case strings.Contains(query, "entries.cancel_requested_at"):
		if conn.script.leaseStateErr != nil {
			return nil, conn.script.leaseStateErr
		}
		var values [][]driver.Value
		if conn.script.leaseStateRead < len(conn.script.leaseStates) {
			values = conn.script.leaseStates[conn.script.leaseStateRead]
			conn.script.leaseStateRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "cancel_requested_at", "status"}, values: values}, nil
	case strings.Contains(query, "SELECT queue_state, lease_owner"):
		if conn.script.confirmationErr != nil {
			return nil, conn.script.confirmationErr
		}
		var values [][]driver.Value
		if conn.script.confirmationRead < len(conn.script.confirmations) {
			values = conn.script.confirmations[conn.script.confirmationRead]
			conn.script.confirmationRead++
		}
		return &scriptRows{columns: []string{"queue_state", "lease_owner", "lease_generation", "lease_expires_at", "attempt"}, values: values}, nil
	case strings.Contains(query, "FROM hecaton.jobs"):
		if conn.script.jobErr != nil {
			return nil, conn.script.jobErr
		}
		return &scriptRows{columns: []string{"job_id", "status", "prompt", "model", "sandbox", "idempotency_key", "request_hash", "created_at", "started_at", "finished_at", "result", "error", "event_count"}, values: conn.script.job}, nil
	case strings.Contains(query, "FROM hecaton.events"):
		if conn.script.eventsErr != nil {
			return nil, conn.script.eventsErr
		}
		return &scriptRows{columns: []string{"sequence", "event_type", "event_data", "created_at"}, values: conn.script.events}, nil
	case strings.Contains(query, "WITH operation_clock"):
		if conn.script.statsErr != nil {
			return nil, conn.script.statsErr
		}
		return &scriptRows{columns: []string{"waiting", "leased", "retry_wait", "dead", "oldest_milliseconds"}, values: conn.script.stats}, nil
	case strings.Contains(query, "schema_migrations"):
		return &scriptRows{columns: []string{"version", "name"}, values: conn.script.migration}, nil
	case strings.Contains(query, "queue_counters"):
		return &scriptRows{columns: []string{"waiting", "leased", "retry_wait", "dead"}, values: conn.script.counter}, nil
	default:
		return nil, errors.New("unexpected query")
	}
}

func (conn *scriptConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	conn.script.mu.Lock()
	defer conn.script.mu.Unlock()
	conn.script.executions = append(conn.script.executions, query)

	switch {
	case strings.Contains(query, "INSERT INTO hecaton.events"):
		return driver.RowsAffected(conn.script.eventInsertRows), conn.script.eventInsertErr
	case strings.Contains(query, "SET event_count = $2"):
		return driver.RowsAffected(conn.script.eventCountRows), conn.script.eventCountErr
	case strings.Contains(query, "lease_expires_at = $5"):
		return driver.RowsAffected(conn.script.heartbeatRows), conn.script.heartbeatErr
	case strings.Contains(query, "UPDATE hecaton.queue_entries"):
		return driver.RowsAffected(conn.script.claimEntryRows), conn.script.claimEntryErr
	case strings.Contains(query, "INSERT INTO hecaton.attempts"):
		return driver.RowsAffected(conn.script.attemptRows), conn.script.attemptErr
	case strings.Contains(query, "waiting = waiting - $2"):
		return driver.RowsAffected(conn.script.claimCounterRows), conn.script.claimCounterErr
	case strings.Contains(query, "INSERT INTO hecaton.jobs"):
		return driver.RowsAffected(conn.script.jobInsertRows), conn.script.jobInsertErr
	case strings.Contains(query, "INSERT INTO hecaton.queue_entries"):
		return driver.RowsAffected(conn.script.entryRows), conn.script.entryErr
	case strings.Contains(query, "UPDATE hecaton.queue_counters"):
		return driver.RowsAffected(conn.script.updateRows), conn.script.updateErr
	default:
		return nil, errors.New("unexpected execution")
	}
}

type scriptTx struct {
	script *databaseScript
}

func (tx *scriptTx) Commit() error {
	tx.script.mu.Lock()
	defer tx.script.mu.Unlock()
	tx.script.transactions = append(tx.script.transactions, "commit")
	return tx.script.commitErr
}

func (tx *scriptTx) Rollback() error {
	tx.script.mu.Lock()
	defer tx.script.mu.Unlock()
	tx.script.transactions = append(tx.script.transactions, "rollback")
	return tx.script.rollbackErr
}

type scriptRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (rows *scriptRows) Columns() []string { return rows.columns }

func (rows *scriptRows) Close() error { return nil }

func (rows *scriptRows) Next(destination []driver.Value) error {
	if rows.index >= len(rows.values) {
		return io.EOF
	}
	copy(destination, rows.values[rows.index])
	rows.index++
	return nil
}

package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	queue "github.com/zfusx/hecaton/internal/store"
)

func TestAppendEventCommitsFencedSequenceAndAudit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	script := eventScript(eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 7, backendNow))
	writer, closeDB := newScriptEventWriter(t, script)
	defer closeDB()

	input := queue.EventInput{Type: "codex", Data: []byte(`{"type":"answer","text":"one"}`)}
	event, err := writer.AppendEvent(context.Background(), token, input)
	if err != nil {
		t.Fatal(err)
	}
	if event.Seq != 8 || event.JobID != token.JobID || event.Type != input.Type || !event.At.Equal(backendNow) || string(event.Data) != string(input.Data) {
		t.Fatalf("event = %+v", event)
	}
	input.Data[0] = '['
	if string(event.Data) != `{"type":"answer","text":"one"}` {
		t.Fatal("returned event aliases caller data")
	}

	queries := script.Queries()
	if len(queries) != 1 || strings.Count(queries[0], "clock_timestamp()") != 1 || !strings.Contains(queries[0], "FOR UPDATE OF entries, jobs") {
		t.Fatalf("lease query = %v", queries)
	}
	executions := script.Executions()
	if len(executions) != 2 {
		t.Fatalf("execution count = %d, want 2", len(executions))
	}
	for _, fragment := range []string{"INSERT INTO hecaton.events", "$4::jsonb", "attempt, lease_generation", "created_at", "entries.lease_owner = $8", "entries.lease_generation = $6", "entries.lease_expires_at = $9", "attempts.attempt = $5", "attempts.lease_generation = $6", "attempts.lease_owner = $8", "attempts.finished_at IS NULL", "entries.cancel_requested_at IS NULL", "entries.lease_expires_at > $7"} {
		if !strings.Contains(executions[0], fragment) {
			t.Errorf("event insert does not contain %q", fragment)
		}
	}
	for _, fragment := range []string{"SET event_count = $2", "status = 'running'", "event_count = $3", "entries.lease_owner = $4", "entries.lease_generation = $5", "entries.lease_expires_at = $6", "attempts.attempt = $8", "attempts.lease_generation = $5", "attempts.lease_owner = $4", "attempts.finished_at IS NULL", "entries.cancel_requested_at IS NULL", "entries.lease_expires_at > $7"} {
		if !strings.Contains(executions[1], fragment) {
			t.Errorf("event count update does not contain %q", fragment)
		}
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestAppendEventReturnsStableLeaseOutcomesWithoutWriting(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	tests := map[string]struct {
		row  []driver.Value
		want error
	}{
		"cancel requested": {
			row:  eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, backendNow.Add(-time.Second), 2, "running", 1, backendNow),
			want: queue.ErrCancelRequested,
		},
		"completed": {
			row:  eventLeaseRow("done", nil, int64(token.Generation), nil, nil, 2, "succeeded", 2, backendNow),
			want: queue.ErrTerminal,
		},
		"dead": {
			row:  eventLeaseRow("dead", nil, int64(token.Generation), nil, nil, 2, "failed", 2, backendNow),
			want: queue.ErrTerminal,
		},
		"stale owner": {
			row:  eventLeaseRow("leased", "worker-b", int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow),
			want: queue.ErrLeaseLost,
		},
		"stale generation": {
			row:  eventLeaseRow("leased", token.Owner, int64(token.Generation+1), token.ExpiresAt, nil, 2, "running", 1, backendNow),
			want: queue.ErrLeaseLost,
		},
		"stale expiry": {
			row:  eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt.Add(time.Second), nil, 2, "running", 1, backendNow),
			want: queue.ErrLeaseLost,
		},
		"expired": {
			row:  eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, token.ExpiresAt),
			want: queue.ErrLeaseLost,
		},
		"requeued": {
			row:  eventLeaseRow("retry_wait", nil, int64(token.Generation), nil, nil, 2, "queued", 1, backendNow),
			want: queue.ErrLeaseLost,
		},
		"missing": {want: queue.ErrLeaseLost},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := eventScript(test.row)
			writer, closeDB := newScriptEventWriter(t, script)
			defer closeDB()

			_, err := writer.AppendEvent(context.Background(), token, validEventInput())
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			if len(script.Executions()) != 0 {
				t.Fatal("lease outcome executed a write")
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestAppendEventRejectsIncompatibleProjection(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	missingAudit := eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow)
	missingAudit[6], missingAudit[7] = nil, nil
	wrongAuditGeneration := eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow)
	wrongAuditGeneration[6] = int64(token.Generation + 1)
	wrongAuditOwner := eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow)
	wrongAuditOwner[7] = "worker-b"
	finishedAudit := eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow)
	finishedAudit[8], finishedAudit[9] = backendNow.Add(-time.Second), "succeeded"
	tests := map[string][]driver.Value{
		"unknown state":          eventLeaseRow("unknown", nil, 0, nil, nil, 0, "queued", 0, backendNow),
		"done running job":       eventLeaseRow("done", nil, int64(token.Generation), nil, nil, 2, "running", 1, backendNow),
		"done with owner":        eventLeaseRow("done", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "succeeded", 1, backendNow),
		"waiting with owner":     eventLeaseRow("available", token.Owner, int64(token.Generation), nil, nil, 2, "queued", 1, backendNow),
		"leased queued job":      eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "queued", 1, backendNow),
		"leased missing owner":   eventLeaseRow("leased", nil, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, backendNow),
		"zero generation":        eventLeaseRow("leased", token.Owner, 0, token.ExpiresAt, nil, 2, "running", 1, backendNow),
		"zero attempt":           eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 0, "running", 1, backendNow),
		"negative generation":    eventLeaseRow("leased", token.Owner, -1, token.ExpiresAt, nil, 2, "running", 1, backendNow),
		"negative attempt":       eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, -1, "running", 1, backendNow),
		"large attempt":          eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, int64(math.MaxInt32)+1, "running", 1, backendNow),
		"negative count":         eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", -1, backendNow),
		"sequence exhausted":     eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", math.MaxInt64, backendNow),
		"zero backend clock":     eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 1, time.Time{}),
		"missing attempt audit":  missingAudit,
		"wrong audit generation": wrongAuditGeneration,
		"wrong audit owner":      wrongAuditOwner,
		"finished attempt audit": finishedAudit,
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) {
			script := eventScript(row)
			writer, closeDB := newScriptEventWriter(t, script)
			defer closeDB()

			_, err := writer.AppendEvent(context.Background(), token, validEventInput())
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
			if len(script.Executions()) != 0 {
				t.Fatal("incompatible projection executed a write")
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestAppendEventRollsBackEveryWriteFailure(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	tests := map[string]func(*databaseScript){
		"begin":           func(script *databaseScript) { script.beginErr = errors.New("offline") },
		"lease query":     func(script *databaseScript) { script.eventLeaseErr = errors.New("offline") },
		"event insert":    func(script *databaseScript) { script.eventInsertErr = errors.New("offline") },
		"zero event rows": func(script *databaseScript) { script.eventInsertRows = 0 },
		"many event rows": func(script *databaseScript) { script.eventInsertRows = 2 },
		"count update":    func(script *databaseScript) { script.eventCountErr = errors.New("offline") },
		"zero count rows": func(script *databaseScript) { script.eventCountRows = 0 },
		"many count rows": func(script *databaseScript) { script.eventCountRows = 2 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := eventScript(eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 3, backendNow))
			mutate(script)
			writer, closeDB := newScriptEventWriter(t, script)
			defer closeDB()

			_, err := writer.AppendEvent(context.Background(), token, validEventInput())
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
			if name != "begin" {
				assertRolledBackWithoutCommit(t, script)
			}
		})
	}
}

func TestAppendEventConfirmsAmbiguousCommitByImmutableAudit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	script := eventScript(eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 7, backendNow))
	script.commitErr = errors.New("connection lost during commit")
	script.eventConfirmations = [][][]driver.Value{{{
		"codex", true, int64(2), int64(token.Generation), token.Owner, backendNow, int64(8),
	}}}
	writer, closeDB := newScriptEventWriter(t, script)
	defer closeDB()

	event, err := writer.AppendEvent(context.Background(), token, validEventInput())
	if err != nil || event.Seq != 8 {
		t.Fatalf("event=%+v error=%v", event, err)
	}
	if queries := script.Queries(); len(queries) != 2 || !strings.Contains(queries[1], "events.event_data = $3::jsonb") {
		t.Fatalf("confirmation queries = %v", queries)
	}
}

func TestAppendEventRejectsUnconfirmedAmbiguousCommit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	token := eventToken(backendNow.Add(time.Minute))
	tests := map[string][][]driver.Value{
		"missing event": nil,
		"wrong data":    {{"codex", false, int64(2), int64(token.Generation), token.Owner, backendNow, int64(8)}},
		"wrong attempt": {{"codex", true, int64(3), int64(token.Generation), token.Owner, backendNow, int64(8)}},
		"wrong owner":   {{"codex", true, int64(2), int64(token.Generation), "worker-b", backendNow, int64(8)}},
		"wrong clock":   {{"codex", true, int64(2), int64(token.Generation), token.Owner, backendNow.Add(time.Second), int64(8)}},
		"lagging count": {{"codex", true, int64(2), int64(token.Generation), token.Owner, backendNow, int64(7)}},
	}
	for name, confirmation := range tests {
		t.Run(name, func(t *testing.T) {
			script := eventScript(eventLeaseRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, 2, "running", 7, backendNow))
			script.commitErr = errors.New("connection lost during commit")
			script.eventConfirmations = [][][]driver.Value{confirmation}
			writer, closeDB := newScriptEventWriter(t, script)
			defer closeDB()

			_, err := writer.AppendEvent(context.Background(), token, validEventInput())
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}
}

func TestAppendEventRejectsInvalidInputBeforeTransaction(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 16, 20, 0, 0, time.UTC)
	validToken := eventToken(backendNow.Add(time.Minute))
	invalidUTF8 := string([]byte{0xff})
	tests := []struct {
		token queue.LeaseToken
		input queue.EventInput
	}{
		{token: queue.LeaseToken{Owner: validToken.Owner, Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt}, input: validEventInput()},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: " ", Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt}, input: validEventInput()},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: validToken.Owner, ExpiresAt: validToken.ExpiresAt}, input: validEventInput()},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: validToken.Owner, Generation: math.MaxInt64 + 1, ExpiresAt: validToken.ExpiresAt}, input: validEventInput()},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: validToken.Owner, Generation: validToken.Generation}, input: validEventInput()},
		{token: validToken, input: queue.EventInput{Data: []byte(`{}`)}},
		{token: validToken, input: queue.EventInput{Type: strings.Repeat("x", 65), Data: []byte(`{}`)}},
		{token: validToken, input: queue.EventInput{Type: invalidUTF8, Data: []byte(`{}`)}},
		{token: validToken, input: queue.EventInput{Type: "codex", Data: []byte(`not-json`)}},
	}
	for _, test := range tests {
		script := compatibleScript()
		writer, closeDB := newScriptEventWriter(t, script)
		if _, err := writer.AppendEvent(context.Background(), test.token, test.input); err == nil {
			t.Fatal("expected validation error")
		}
		if len(script.Transactions()) != 0 {
			t.Fatal("invalid input opened a transaction")
		}
		closeDB()
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	script := compatibleScript()
	writer, closeDB := newScriptEventWriter(t, script)
	defer closeDB()
	if _, err := writer.AppendEvent(ctx, validToken, validEventInput()); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewEventWriterRejectsNilDatabase(t *testing.T) {
	if _, err := NewEventWriter(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptEventWriter(t *testing.T, script *databaseScript) (*EventWriter, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	writer, err := NewEventWriter(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return writer, func() { _ = db.Close() }
}

func eventScript(row []driver.Value) *databaseScript {
	script := compatibleScript()
	if row != nil {
		script.eventLeases = [][][]driver.Value{{row}}
	}
	return script
}

func eventToken(expiresAt time.Time) queue.LeaseToken {
	return queue.LeaseToken{
		JobID:      "0123456789abcdef0123456789abcdef",
		Owner:      "worker-a",
		Generation: 5,
		ExpiresAt:  expiresAt,
	}
}

func validEventInput() queue.EventInput {
	return queue.EventInput{Type: "codex", Data: []byte(`{"type":"answer"}`)}
}

func eventLeaseRow(state string, owner any, generation int64, expiresAt, cancelAt any, attempt int64, status string, eventCount int64, backendNow time.Time) []driver.Value {
	auditGeneration, auditOwner := any(nil), any(nil)
	if state == "leased" && generation > 0 && attempt > 0 {
		auditGeneration, auditOwner = generation, owner
	}
	return []driver.Value{state, owner, generation, expiresAt, cancelAt, attempt, auditGeneration, auditOwner, nil, nil, status, eventCount, backendNow}
}

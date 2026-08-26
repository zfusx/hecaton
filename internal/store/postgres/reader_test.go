package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

func TestReaderGetMapsJobProjection(t *testing.T) {
	createdAt := time.Date(2026, 8, 25, 10, 0, 0, 0, time.FixedZone("test", 3600))
	finishedAt := createdAt.Add(2 * time.Minute)
	script := compatibleScript()
	script.job = [][]driver.Value{{
		"0123456789abcdef0123456789abcdef",
		"succeeded",
		"prompt",
		"model",
		"read-only",
		"idem",
		"request-hash",
		createdAt,
		createdAt.Add(time.Second),
		finishedAt,
		"result",
		"",
		int64(2),
	}}
	reader, closeDB := newScriptReader(t, script)
	defer closeDB()

	job, err := reader.Get(context.Background(), "0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != domain.StatusSucceeded || job.IdempotencyKey != "idem" || job.EventCount != 2 {
		t.Fatalf("unexpected job projection: %+v", job)
	}
	if job.CreatedAt.Location() != time.UTC || job.StartedAt == nil || job.FinishedAt == nil {
		t.Fatalf("timestamps were not normalized: %+v", job)
	}
}

func TestReaderGetClassifiesFailures(t *testing.T) {
	tests := map[string]struct {
		mutate func(*databaseScript)
		want   error
	}{
		"not found": {
			mutate: func(script *databaseScript) { script.job = nil },
			want:   queue.ErrNotFound,
		},
		"backend": {
			mutate: func(script *databaseScript) { script.jobErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"invalid status": {
			mutate: func(script *databaseScript) {
				script.job = queuedJobRow()
				script.job[0][1] = "unknown"
			},
			want: queue.ErrSchemaIncompatible,
		},
		"negative event count": {
			mutate: func(script *databaseScript) {
				script.job = queuedJobRow()
				script.job[0][12] = int64(-1)
			},
			want: queue.ErrSchemaIncompatible,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			test.mutate(script)
			reader, closeDB := newScriptReader(t, script)
			defer closeDB()

			_, err := reader.Get(context.Background(), "job")
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestReaderGetPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader, closeDB := newScriptReader(t, compatibleScript())
	defer closeDB()

	_, err := reader.Get(ctx, "job")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestReaderEventsAfterReturnsContiguousCopy(t *testing.T) {
	script := compatibleScript()
	script.job = queuedJobRow()
	script.job[0][12] = int64(3)
	eventAt := time.Date(2026, 8, 25, 12, 0, 0, 0, time.UTC)
	script.events = [][]driver.Value{
		{int64(2), "codex", []byte(`{"value":2}`), eventAt},
		{int64(3), "terminal", []byte(`{"value":3}`), eventAt.Add(time.Second)},
	}
	reader, closeDB := newScriptReader(t, script)
	defer closeDB()

	events, err := reader.EventsAfter(context.Background(), "job", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Seq != 2 || events[1].Seq != 3 || events[0].JobID != "job" {
		t.Fatalf("unexpected events: %+v", events)
	}
	var data map[string]int
	if err := json.Unmarshal(events[1].Data, &data); err != nil || data["value"] != 3 {
		t.Fatalf("unexpected event data %s: %v", events[1].Data, err)
	}
}

func TestReaderEventsAfterRejectsInvalidProjection(t *testing.T) {
	tests := map[string][][]driver.Value{
		"gap": {
			{int64(3), "codex", []byte(`{}`), time.Now()},
		},
		"invalid json": {
			{int64(2), "codex", []byte(`{`), time.Now()},
		},
		"short projection": {},
	}
	for name, eventRows := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			script.job = queuedJobRow()
			script.job[0][12] = int64(2)
			script.events = eventRows
			reader, closeDB := newScriptReader(t, script)
			defer closeDB()

			_, err := reader.EventsAfter(context.Background(), "job", 1)
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
		})
	}
}

func TestReaderEventsAfterSkipsEventQueryAtTail(t *testing.T) {
	script := compatibleScript()
	script.job = queuedJobRow()
	reader, closeDB := newScriptReader(t, script)
	defer closeDB()

	events, err := reader.EventsAfter(context.Background(), "job", math.MaxUint64)
	if err != nil || len(events) != 0 {
		t.Fatalf("events = %+v, error = %v", events, err)
	}
	if queries := script.Queries(); len(queries) != 1 {
		t.Fatalf("query count = %d, want 1", len(queries))
	}
}

func TestReaderStats(t *testing.T) {
	script := compatibleScript()
	script.stats = [][]driver.Value{{int64(4), int64(3), int64(2), int64(1), int64(1500)}}
	reader, closeDB := newScriptReader(t, script)
	defer closeDB()

	stats, err := reader.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Waiting != 4 || stats.Leased != 3 || stats.RetryWaiting != 2 || stats.Dead != 1 || stats.OldestAvailableAge != 1500*time.Millisecond {
		t.Fatalf("unexpected statistics: %+v", stats)
	}
}

func TestReaderStatsClassifiesFailures(t *testing.T) {
	tests := map[string]struct {
		mutate func(*databaseScript)
		want   error
	}{
		"missing counter": {
			mutate: func(script *databaseScript) { script.stats = nil },
			want:   queue.ErrSchemaIncompatible,
		},
		"negative": {
			mutate: func(script *databaseScript) {
				script.stats = [][]driver.Value{{int64(-1), int64(0), int64(0), int64(0), int64(0)}}
			},
			want: queue.ErrSchemaIncompatible,
		},
		"duration overflow": {
			mutate: func(script *databaseScript) {
				script.stats = [][]driver.Value{{int64(0), int64(0), int64(0), int64(0), int64(math.MaxInt64)}}
			},
			want: queue.ErrSchemaIncompatible,
		},
		"backend": {
			mutate: func(script *databaseScript) { script.statsErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			test.mutate(script)
			reader, closeDB := newScriptReader(t, script)
			defer closeDB()

			_, err := reader.Stats(context.Background())
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestReaderSurfaceIsReadOnly(t *testing.T) {
	script := compatibleScript()
	script.job = queuedJobRow()
	script.job[0][12] = int64(1)
	script.events = [][]driver.Value{{int64(1), "codex", []byte(`{}`), time.Now()}}
	script.stats = [][]driver.Value{{int64(0), int64(0), int64(0), int64(0), int64(0)}}
	reader, closeDB := newScriptReader(t, script)
	defer closeDB()

	ctx := context.Background()
	if _, err := reader.Get(ctx, "job"); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.EventsAfter(ctx, "job", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Stats(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reader.Probe(ctx); err != nil {
		t.Fatal(err)
	}

	for _, query := range script.Queries() {
		normalized := strings.ToUpper(strings.TrimSpace(query))
		if !strings.HasPrefix(normalized, "SELECT") && !strings.HasPrefix(normalized, "WITH") {
			t.Errorf("non-read query: %s", normalized)
		}
		for _, forbidden := range []string{"INSERT ", "UPDATE ", "DELETE ", "FOR UPDATE"} {
			if strings.Contains(normalized, forbidden) {
				t.Errorf("read surface contains %q: %s", forbidden, normalized)
			}
		}
	}
}

func newScriptReader(t *testing.T, script *databaseScript) (*Reader, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	reader, err := NewReader(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return reader, func() { _ = db.Close() }
}

func queuedJobRow() [][]driver.Value {
	return [][]driver.Value{{
		"job",
		"queued",
		"prompt",
		"",
		"read-only",
		nil,
		"request-hash",
		time.Date(2026, 8, 25, 10, 0, 0, 0, time.UTC),
		nil,
		nil,
		"",
		"",
		int64(0),
	}}
}

# Fake-Runner Control-Plane Benchmark

## Scope

Dates: 2026-08-24 baseline and 2026-08-25 post-fix. Host: Apple M4, 10 logical CPUs, 16 GiB memory,
`darwin/arm64`. Go: 1.24.1.

This benchmark exercises the complete Manager and FileStore path with an
in-process fake runner. It includes job submission, atomic job snapshots,
workspace creation, event JSONL append, terminal state, and worker scheduling.
It does not start Codex, call a model, compile a repository, or measure network,
model, sandbox, CPU, or memory capacity.

Two workloads are used:

- `events=0`: no fake Codex events; one terminal event is still persisted.
- `events=8`: eight fake Codex events plus one terminal event per job.

Each group processes exactly 100 jobs, repeated three times:

```bash
go test -run '^$' -bench '^BenchmarkManagerFakeRunner$' \
  -benchtime=100x -count=3 ./internal/service
```

## Pre-fix baseline

Values are median jobs/second; parentheses show the observed three-run range.

| Fake events/job | Workers | Jobs/s | Persisted events/s |
| ---: | ---: | ---: | ---: |
| 0 | 1 | 66.46 (65.56-67.14) | 66.46 |
| 0 | 4 | 65.43 (64.40-65.82) | 65.43 |
| 0 | 8 | 65.95 (64.58-66.22) | 65.95 |
| 0 | 16 | 63.64 (56.84-67.15) | 63.64 |
| 8 | 1 | 48.83 (48.43-63.65) | 439.5 |
| 8 | 4 | 61.97 (60.57-62.20) | 557.8 |
| 8 | 8 | 61.93 (61.22-62.25) | 557.4 |
| 8 | 16 | 57.73 (44.59-60.93) | 519.6 |

## Post-fix result

T-022 replaced global admission and terminal serialization with capacity
reservations and striped locks. FileStore now serializes per job and
group-commits concurrent creates to its durable WAL. The identical benchmark
command produced:

| Fake events/job | Workers | Jobs/s | Persisted events/s |
| ---: | ---: | ---: | ---: |
| 0 | 1 | 83.25 (81.94-83.58) | 83.25 |
| 0 | 4 | 79.79 (79.72-80.87) | 79.79 |
| 0 | 8 | 81.73 (81.28-84.16) | 81.73 |
| 0 | 16 | 81.63 (81.17-83.41) | 81.63 |
| 8 | 1 | 80.64 (80.60-81.22) | 725.8 |
| 8 | 4 | 82.50 (81.44-82.75) | 742.5 |
| 8 | 8 | 82.65 (81.61-89.40) | 743.8 |
| 8 | 16 | 82.86 (82.16-83.89) | 745.8 |

This benchmark submits from one goroutine, so it does not exercise create-WAL
grouping as strongly as the concurrent HTTP reliability profile. Its primary
post-fix signal is that per-job completion/event persistence no longer falls
behind one process-wide FileStore and terminal lock.

## Findings

- Before T-022, increasing workers did not improve zero-event throughput and
  the event-heavy workload centered near 558 persisted events/second.
- After T-022, the full matrix centers near 80-83 jobs/second. The event-heavy
  workload centers near 726-746 events/second without degrading at 16 workers.
- The sequential benchmark still does not gain much from additional workers;
  snapshot `fsync`, workspace filesystem work, and benchmark submission order
  remain shared host limits.
- The concurrent HTTP profile is the admission result: at 256 clients, submit
  p95 fell from 4,059.630 ms to 171.784 ms while preserving durable acceptance.
- For real multi-minute Codex jobs, the measured control-plane ceiling is far
  above the expected job completion rate on this host. Model quota, repository
  tools, CPU, and memory remain the practical limits at 4-8 active jobs.

## Decision impact

Keep the default at four workers. The single-node control plane now passes the
exploratory concurrent admission gate, but fake jobs do not justify more real
Codex workers. A real capacity claim still requires approval-gated T-012 with an
explicit model, quota, workload, duration, and budget. The create WAL also needs
bounded retention/compaction before production certification.

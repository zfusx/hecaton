# Capacity Planning

There is no honest single concurrency number for an agent system. The usable
value is the minimum of host capacity, configured worker slots, OpenAI request
quota, OpenAI token quota, sandbox capacity, and budget.

## Core formulas

```text
required active jobs = jobs/minute * average job seconds / 60
worker jobs/minute   = worker slots * 60 / average job seconds
RPM jobs/minute      = API RPM / average model calls per job
TPM jobs/minute      = API TPM / average tokens per job
effective throughput = minimum of the known limits above
```

`GET /v1/capacity` calculates these values from runtime configuration. A zero
RPM or TPM is reported as unknown, never treated as infinite.

## Current host starting envelope

Inspected host: 10 logical CPU cores, 16 GiB memory, arm64.

| Workload | Initial slots | Expected constraint |
| --- | ---: | --- |
| large builds/tests, 2+ GiB per job | 2-4 | memory and compiler CPU |
| normal repository work | 4-8 | memory, disk, API tokens |
| read-only/light remote work | 8-12 | API tokens and subprocess overhead |

These are boot values, not benchmarks. Start at 4. Observe resident memory,
load, disk latency, job p95, API throttling, and failure rate. Increase one step
at a time. The queue can hold more work than the host can run; that does not
increase throughput.

The fake-runner control-plane benchmark found approximately 49-66 completed
jobs/second and no scaling benefit beyond four workers because the single-node
FileStore path serialized the short synthetic jobs. This is not a real Codex
capacity measurement. See `docs/BENCHMARK.md`.

## Measured real-Luna burst envelope

The owner-authorized T-026 run completed 50 simultaneous identical no-tool jobs
through four configured gateway workers and queue capacity 64. All 50 succeeded
and the queue drained in 21.936 seconds, but queue-wait p95 was 18.700 seconds
and public submit p95 was 573.842 ms. This is a burst measurement, not a
sustainable arrival-rate SLO.

The warm-up plus burst consumed 480,261 input-plus-output tokens. Only one of
50 burst calls reported cached input; 49 wrote the cacheable prefix. Capacity
planning must therefore use uncached or cache-write token consumption for this
`codex exec` pattern unless a later controlled test proves stable cache routing.
Prompt caching is not response caching and did not reduce the 50 independent
model calls.

The deployed real service remains at one active worker plus eight queued jobs.
Do not set a sustained limit from the 21.936-second drain: Certificate B still
requires representative coding work, current project quota evidence, at least
30 jobs per step, a declared arrival rate and latency SLO, and a 30-minute final
hold with budget headroom.

## Verified local 200-user direct Responses envelope

The T-034 fast-lane design separates lightweight answer-only API streams from
Codex coding jobs. In exact opt-in hybrid mode, eligible `/v1/responses`
requests use one shared Go HTTP transport and a nonblocking 200-slot admission
gate. They do not create a workspace, start Codex, enter QueueStore, or hold a
database transaction. Native jobs and requests requiring durable idempotency
remain on the existing Codex lane.

This makes 4 vCPU and 8 GB a reasonable local target: the gateway holds
goroutines, sockets, bounded buffers, and transport state while model
computation remains upstream. T-037 now proves 200 simultaneous public
fake-upstream requests—100 JSON and 100 SSE—with no application queue, Codex
runner, or workspace. Five race runs measured peak/drain at 409/7 file
descriptors, 1007/4 goroutines, and 9.01-10.25/4.33-5.46 MiB Go heap-in-use.
T-038 completes the exact Docker envelope: one reproducible fake-only run
admitted and completed 200/200, measured 59.864 ms p95 and 60.093 ms maximum
arrival, rejected request 201 in 101.375 microseconds, and recorded 25.9 MiB
process RSS high-water plus zero OOM events under enforced four-CPU and 8-GiB
cgroups. Readiness passed before and after, and the evidence bundle's SHA-256
manifest verified. The complete gates are in
`RESPONSES_FAST_LANE_CONTRACT.md`.

“Without waiting” means no Hecaton application queue: admission either starts
the upstream request immediately or returns `429 fast_lane_full`. It cannot
remove network or model latency and cannot override the OpenAI project's RPM,
TPM, concurrent-request, budget, or availability limits. A fake-upstream pass
therefore proves the local control plane only; a paid account-quota certificate
requires separate authorization and budget. T-040 below records that separate,
bounded evaluation.

## Verified real-API 100-user direct Responses peak

The separately authorized T-040 native-host run tested the same direct lane
against the real OpenAI Responses API with `gpt-5.6-luna`. A one-call canary
passed first. One synchronized, no-retry burst then launched 100 unique
short-answer requests—50 JSON and 50 typed SSE—through a 100-slot gateway on a
four-CPU/8-GiB systemd envelope.

| Measurement | Result |
| --- | ---: |
| HTTP and lane reconciliation | 100/100 HTTP 200, 100/100 direct |
| Correctness | 100/100 exact answers; 50/50 terminal SSE streams |
| Errors and retries | zero 429/5xx; zero retry |
| Burst wall time | 2.961 s |
| TTFB p50/p95/p99/max | 1.949/2.446/2.722/2.958 s |
| Total latency p50/p95/p99/max | 2.142/2.546/2.822/2.959 s |
| Burst CPU | 0.215 CPU-seconds; 5.95% of one core average |
| Process RSS high-water | 22.19 MiB |
| Cgroup memory peak | 14.71 MiB |
| Connection/descriptor peak | 100 established inbound; 107 file descriptors |
| Token usage | 2,400 input + 1,111 output = 3,511 total |
| Cached input | zero tokens |

The correct public peak statement is therefore: **200 simultaneous clients are
verified against the local fake-upstream certificate, and 100 simultaneous
clients are verified against the real OpenAI API.** The real run demonstrates
that the gateway's local CPU and memory cost is small; most elapsed time is
network/model processing. It does not prove a sustained arrival-rate SLO,
large-output streams, a different OpenAI project's limits, or 200 simultaneous
real generations.

An 8-vCPU/16-GiB host should not be assigned a marketing maximum by linear
extrapolation. The implementation accepts a configured direct limit up to
1,024, but that is a guardrail, not a benchmark. Keep any public deployment at
the highest real, representative concurrency that has passed its own sustained
quota, latency, cancellation, memory, descriptor, and failure-rate gate.

### Community certificate wanted: 8 vCPU / 16 GiB

Contributions are welcome from operators who can fund and authorize a larger
real-API test. The maintainers cannot currently fund enough paid calls to find
the maximum real concurrency on an 8-vCPU/16-GiB host. Contributors must use
their own OpenAI project and approved quota; do not share credentials, use a
public service, rotate accounts to bypass limits, or include secrets in an
issue, pull request, log, or evidence bundle.

A comparable certificate should:

1. Build an exact public Hecaton commit and run one isolated gateway with an
   owner-only secret projection, no public listener, and explicit CPU, memory,
   PID, and descriptor bounds.
2. Set a hard call/token/spend budget before testing. Run one canary, then
   increase concurrency in declared stages such as 200, 400, 800, and at most
   the current 1,024-slot guardrail. Never retry a paid request automatically.
3. Use unique, bounded prompts with a published workload definition. Exercise
   both JSON and typed SSE, validate every terminal answer, and record whether
   any cached input was reported.
4. Stop at the first failed stage or unexpected resource condition. Report
   Hecaton rejections separately from upstream 429/5xx, timeouts, and model
   latency; do not hide failures by queueing or lowering the requested count.
5. Publish redacted evidence for commit/model identity, account limit headers,
   request and completion counts, p50/p95/p99/max TTFB and total latency, token
   usage, wall time, CPU-seconds, RSS/cgroup memory, descriptors, connections,
   cancellation/drain behavior, and checksum verification.

The highest stage satisfying its declared correctness, latency, resource, and
error gates becomes a new verified result. It still applies only to that model,
project tier, region, prompt/output distribution, and test duration. A short
burst must not be presented as sustained production capacity.

## Example

Assume 180-second jobs, six model calls/job, 40,000 tokens/job, 12 worker slots,
600 RPM, and 4,000,000 TPM:

```text
workers = 12 * 60 / 180     = 4 jobs/minute
RPM     = 600 / 6           = 100 jobs/minute
TPM     = 4,000,000 / 40,000 = 100 jobs/minute
result  = 4 jobs/minute, worker-bound
```

For 60 jobs/minute with the same 180-second mean, 180 active jobs are required.
That is a fleet problem: roughly 45 four-slot nodes before headroom, plus enough
OpenAI quota for about 360 RPM and 2.4M TPM under these assumptions.

## API versus subscription

Use API authentication for production concurrency. It gives explicit projects,
budgets, observable limit headers, and quota-increase paths. Use a subscription
session only for a dedicated owner or controlled internal workload. Begin with
2-4 subscription workers and treat any higher number as an experiment, because
subscription usage limits are not a service capacity contract.

Do not rotate among accounts or keys to bypass limits. Scale through approved
project quota, lower tokens/job, shorter jobs, caching/deduplication, and more
sandbox workers only when the upstream quota supports them.

## Benchmark gate before production

Collect at least:

- job duration p50/p95/p99;
- model calls and tokens per job;
- peak RSS, CPU seconds, disk bytes, and child-process count per job;
- queue wait p95 and cancellation latency;
- retry/429 rate and effective RPM/TPM;
- success rate by repository/tool profile.

Then set `WORKER_CONCURRENCY`, quota inputs, admission limits, and an explicit
budget. No production concurrency promise should be made before this test.

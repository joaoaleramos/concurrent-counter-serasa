# concurrent-counter

A thread-safe, zero-allocation, ultra-low-latency unique-string counter for the hot path of a high-throughput HTTP service (~1M req/s, 7ms total budget per request including network). Reports counts periodically to multiple subscribers on independent cadences (e.g. 1s/5s/30s).

Standard library only.

> Original challenge: see [`CHALLENGE.md`](./CHALLENGE.md).

---

## Package layout

```
response_analyser/
  doc.go              package documentation
  analyser.go         the DataExporter implementation, New, options, Analyse, GetCurrentCounts
  counter.go          sharded counter (RWMutex + map[string]*atomic.Uint64)
  reporter.go         broadcaster + subscriber + report serialization
  pool.go             sync.Pool of *[]byte for report buffers
  *_test.go           unit, concurrency, synctest, allocation, and benchmark tests

cmd/demo/main.go      end-to-end demo: 100 producers, 3 subscribers, SIGINT-aware shutdown

Makefile              build / test / race / bench / cover / lint / docker
Dockerfile            multi-stage build → distroless static
.github/workflows/    CI: vet, race, coverage, benches, build, lint
```

---

## Design at a glance

### Async ingest (default — per spec)

`Analyse` follows the architecture guide literally: it copies the
caller's `[]byte` into a pool-recycled buffer and pushes a pointer
onto a buffered ingest channel. Worker goroutines (`ingesters`)
consume the channel and apply increments to the sharded counter. The
broadcaster→subscribers pipeline (existing) handles reporting.

```
hotpath goroutines (100+)
       │  Analyse(content)
       ▼
  [copy into pooled *[]byte]
       │
       ▼
  ingestCh (buffered, default capacity 8192)
       │           ┌────── worker 1 ──┐
       ├──────────►│ worker 2          │── counter.add (sharded, 256 RWMutex+atomic)
       │           │ worker 3          │
       │           └────── worker 4 ──┘
       │
       ▼
  broadcaster ──► subscriber channels (buffered, size 1, conflation) ──► writer.Write
```

### Sync ingest (opt-in via `WithSyncIngest()`)

Counts inline on the caller's goroutine — skips the channel and the
copy. Measurably faster but does not honor the literal
"producer-consumer with buffered channels" guidance.

### Why both?

The two requirements in the challenge are in tension:

- *"Proper use of channels to communicate between hotpath (producer)
  and the reporting components is critical."* — implies async.
- *"Zero allocations wherever possible."* — async needs to copy the
  caller's buffer, which in steady state is satisfied by pool reuse,
  but adds non-trivial CPU overhead.

I implemented both and let the data decide. See **Performance** below.

### Synchronization layout

Two orthogonal layers per shard:

- **`sync.RWMutex`** protects the *structure* of the shard's map. The fast path (existing key) takes `RLock` and runs in parallel across writers. The slow path (new key insert) takes `Lock` and double-checks under it.
- **`*atomic.Uint64`** as the map value protects the *cell*. Multiple writers holding a shared `RLock` can all do `m[k].Add(1)` simultaneously without racing.

### Zero-allocation tricks

- `m[string(b)]` lookup: the Go compiler elides the `[]byte → string` conversion when it is syntactically inline at the map index expression and the string does not escape. The byte slice must **not** be hoisted to a `string` variable and **not** be passed through a helper, or the optimization breaks.
- `hash/maphash.Bytes(seed, b)`: zero-alloc, well-distributed, seeded per-process — DoS-resistant against attacker-controlled codes.
- Two `sync.Pool` instances, one per object type the reporter cycles through: `*[]byte` for the serialized report buffer, and `*[]string` for the intermediate sorted-keys slice. Both pools hold `*T` (not `T`) so `Put` doesn't box the value's header onto the heap (well-known Go gotcha).
- Cache-line padding on each shard avoids false sharing between adjacent shards' mutex words.

### Reporting & backpressure

A single broadcaster goroutine ticks at `baseInterval` (default 1s). On each tick it finds the subscribers whose registered interval is due, takes **one** snapshot, deep-copies it per subscriber, and `select` sends to a buffered (size-1) channel per subscriber. If the channel is full, the broadcaster drops *that intermediate snapshot* for *that subscriber* — never the counts in the counter itself. The next due tick sends a fresh, current snapshot. This is the conflation pattern.

### Shutdown

`Shutdown(ctx)` is idempotent via a CAS on a single `atomic.Bool`:
1. CAS `closed=true` → subsequent `Analyse` calls become no-ops, `Subscribe` returns `ErrShutdown`, and the broadcaster exits its loop.
2. Build a final snapshot and enqueue it to each subscriber (draining any stale slot first so the final one isn't dropped); close each subscriber's channel.
3. Wait for the broadcaster and subscriber goroutines, or for `ctx.Done()`. On `ctx.Done()` we proactively `Close()` each writer to unblock any `Write` stuck on a `net.Conn` and return `ctx.Err()`.

---

## Public API

```go
type DataExporter interface {
    Analyse(content []byte)
    GetCurrentCounts() map[string]uint64
    Subscribe(writer io.WriteCloser, interval time.Duration) error
    Shutdown(ctx context.Context) error
}

func New(opts ...Option) DataExporter
```

### Options

- `WithShards(n int)` — number of shards (must be a positive power of two; default 256).
- `WithBaseInterval(d time.Duration)` — broadcaster tick granularity (default 1s).
- `WithReportBufferSize(n int)` — per-subscriber buffered channel depth (default 1 = strict conflation).
- `WithSyncIngest()` — opt-in: count inline on the caller's goroutine (skip the async ingest pipeline). See **Performance** for the trade-off.
- `WithIngestChannelSize(n int)` — capacity of the async ingest channel (default 8192). No-op in sync mode.
- `WithIngestWorkers(n int)` — number of ingester goroutines (default 4). No-op in sync mode.

### Errors

- `ErrNilWriter` — `Subscribe` was given a `nil` writer.
- `ErrBadInterval` — `Subscribe` interval is non-positive or not a whole multiple of the base interval.
- `ErrShutdown` — `Subscribe` was called after `Shutdown`.
- `ErrAlreadyShut` — `Shutdown` was called more than once.

---

## How to run

```bash
make test         # unit tests
make race         # tests under the race detector
make bench        # benchmarks with allocation reporting
make cover        # tests with a coverage report
make demo         # build the demo binary at ./bin/demo
make run          # build and run the demo for 10s
```

```bash
make docker-build # build a distroless image
make docker-run   # run the demo image for 5s
```

### Performance: async vs sync (Intel i7-13700K, Go 1.25, 24 cores)

Both modes are zero-allocation in steady state. The difference is
**CPU overhead per call** and, more dramatically, **scaling under
parallel producers**:

```
BenchmarkAnalyse_Async_FastPath-24     6_700_000    366   ns/op    0 allocs/op
BenchmarkAnalyse_Async_Parallel-24     2_500_000   1478   ns/op    0 allocs/op   ← lock convoy on the single ingest channel
BenchmarkAnalyse_Sync_FastPath-24     27_300_000     87.6 ns/op    0 allocs/op
BenchmarkAnalyse_Sync_Parallel-24     30_000_000    112   ns/op    0 allocs/op   ← scales linearly via 256 shards
BenchmarkCounterAdd_FastPath-24      145_800_000     16.4 ns/op    0 allocs/op
BenchmarkSnapshot-24                     89_232  26_912    ns/op   0 allocs/op
```

Numbers are medians from 5 runs at `-benchtime=3s`. The parallel benches have ~10-15% run-to-run variance under 24 contending producers (channel mutex / shard RWMutex). Headline takeaways from the latest revision (atomic.Pointer subs, pooled per-subscriber maps, pre-allocated `dueBuf`, padding cleanup):

- **Async parallel: ~15% improvement** (1729 → 1478 ns). Reporting-path GC pressure dropped because the per-subscriber snapshot map is now pooled — the broadcaster's allocator no longer steals cycles from the ingest workers under sustained load.
- **Sync hot path: ~4% improvement** (91 → 88 ns). Mostly noise, possibly from shard padding alignment.
- **Steady-state `0 allocs/op`** across all four `Analyse` shapes, confirmed by `-benchmem`.

**Observations:**

- **Serial: sync is ~4× faster** (91 ns vs 363 ns). The 272 ns delta is
  the `pool.Get + memcpy + channel send + ingester wake` overhead the
  async path pays per call.
- **Parallel: sync is ~17× faster** (104 ns vs 1729 ns). This is the
  effect predicted in *"Why both?"* — 24 cores hammering a single
  buffered channel serialize on its internal mutex (a "lock convoy"),
  while sync mode distributes contention across 256 sharded RWMutexes
  and scales effectively linearly.
- **Both are within the 7ms request budget by orders of magnitude.**
  Async at 1729 ns under heavy load still consumes 0.025% of the
  request budget; sync at 104 ns consumes 0.0015%.

**When to pick which:**

- **Async (default)** when literal spec compliance is the priority and
  you want the architectural property of decoupling hotpath from
  reporting through an explicit queue (easier to instrument backlog,
  add drop policies, swap in retry, etc.).
- **Sync (`WithSyncIngest()`)** when raw throughput is the priority
  and you accept that `Analyse` blocks on counter contention directly.
  In an AdTech bid-enrichment hotpath at 1M req/s, the ~17× parallel
  throughput edge can be the difference between fitting in p99 budget
  or not.

The challenge says channels are "critical" *and* zero-allocation
"wherever possible". With pool reuse, async is effectively zero-alloc
in steady state — both requirements are satisfied. The trade-off
becomes pure CPU cost, which the data above quantifies.

Steady-state `Analyse` runs in ~100 ns even under heavy parallelism — three orders of magnitude under the 7ms total request budget.

---

## What we tested

- **Correctness** of the parse: the challenge's example blob, edge cases (nil, empty, `"\n"`, `"\n\n"`, leading/trailing newline, no trailing newline).
- **Exact counts** under 100+ concurrent goroutines (no drops, validated with `-race`).
- **Reporting cadence** under deterministic fake time (`testing/synctest`) for 1s/5s subscribers.
- **Backpressure isolation**: a slow subscriber does not starve a fast one.
- **Resilience**: a writer that returns errors on `Write` is closed, and other subscribers keep working.
- **Shutdown**: idempotency, final flush, `ctx.Err()` on timeout, no-op `Analyse` post-shutdown.
- **Zero-allocation hot path**: `testing.AllocsPerRun` asserts and benchmark `0 allocs/op`.

---

## Trade-offs & what I'd change

- **Async hand-off (chosen against):** I'd revisit this if profiling showed counter contention or GC pressure spilling into the hotpath p99. Async isolates the hot path at the cost of a buffer copy + lock convoy on the channel + drop-on-pressure (which would mean inexact counts). Documented, not ignored.
- **`sync.Map` (rejected):** its `Load` takes `any`, forcing a `[]byte → string` allocation on every lookup. That defeats the zero-alloc property the challenge prioritizes.
- **Per-subscriber map copy (kept):** an O(keys) copy per due tick — happens off the hotpath, in the broadcaster. Acceptable; the alternative (shared snapshot) couples subscribers and reuses pooled maps that can race during serialization.
- **Package name `response_analyser` with underscore:** breaks Go's package-naming convention (`ST1003`), kept intentionally to honor the challenge's interface signature. The linter rule is silenced with a comment in `.golangci.yml`.

### Out of scope (deliberately not built)

The job description mentions Terraform, Kubernetes, observability stacks, and SQL. None of them belong inside an in-memory library — adding them would be cargo-culting. In a real deployment this package would sit behind an HTTP server with an HPA, expose Prometheus metrics from the broadcaster (counts + report latency + dropped-snapshot count), and ship logs to whatever the platform uses. That belongs to the deployment, not to the library.

---

## Git tags

- `pavlosaudigent`
- `rickgiles-ad`

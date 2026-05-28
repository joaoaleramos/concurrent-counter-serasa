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

The single most consequential decision is that **`Analyse` counts synchronously**, rather than the hand-off-to-a-channel-and-process-in-a-worker pattern the architecture guide hints at. Three reasons:

1. **No copy in the hot path.** The caller's buffer is reused after `Analyse` returns, so any async hand-off would need to copy `content` — and that copy is the only material source of allocation in the hot path. Synchronous parsing reads the caller's slice in place via `bytes.IndexByte` (SIMD-accelerated).
2. **No single-channel lock convoy.** 100 producers feeding one `chan []byte` serialize on the channel's internal mutex. That doesn't eliminate contention; it relocates and concentrates it. 256 shards with their own `RWMutex` + per-cell `atomic.Uint64` distribute contention by hash and let many writers increment in parallel.
3. **Exact counts.** A bounded async hand-off has to drop under backpressure, which silently corrupts counts — the very thing the system exists to compute. Synchronous counting cannot lose.

The architecture guide's "producer-consumer with buffered channels" is honored where backpressure actually exists: **between the broadcaster and the subscribers**, not between the hotpath and the counter.

### Synchronization layout

Two orthogonal layers per shard:

- **`sync.RWMutex`** protects the *structure* of the shard's map. The fast path (existing key) takes `RLock` and runs in parallel across writers. The slow path (new key insert) takes `Lock` and double-checks under it.
- **`*atomic.Uint64`** as the map value protects the *cell*. Multiple writers holding a shared `RLock` can all do `m[k].Add(1)` simultaneously without racing.

### Zero-allocation tricks

- `m[string(b)]` lookup: the Go compiler elides the `[]byte → string` conversion when it is syntactically inline at the map index expression and the string does not escape. The byte slice must **not** be hoisted to a `string` variable and **not** be passed through a helper, or the optimization breaks.
- `hash/maphash.Bytes(seed, b)`: zero-alloc, well-distributed, seeded per-process — DoS-resistant against attacker-controlled codes.
- `sync.Pool` holds `*[]byte` (not `[]byte`) so `Put` doesn't box the slice header onto the heap.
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

### Sample benchmark output (Intel i7-13700K, Go 1.25, 24 cores)

```
BenchmarkAnalyse_FastPath-24       12_233_887     88.93 ns/op     0 B/op     0 allocs/op
BenchmarkAnalyse_Parallel-24       12_283_233    106.9  ns/op     0 B/op     0 allocs/op
BenchmarkCounterAdd_FastPath-24    72_897_188     16.45 ns/op     0 B/op     0 allocs/op
BenchmarkSnapshot-24                   45_483    26_278 ns/op     0 B/op     0 allocs/op
```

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

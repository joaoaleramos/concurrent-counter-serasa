package response_analyser

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults chosen so out-of-the-box construction (`New()`) matches the
// challenge's stated assumptions (1s base reporting cadence, ~100 hot
// goroutines). They can all be overridden via Option.
const (
	defaultShardCount        = 256             // power of two; ~4× hot goroutines gives low collision under heavy parallelism
	defaultBaseInterval      = time.Second     // tick granularity for the reporter
	defaultReportBufSize     = 1               // 1-deep buffer per subscriber — conflation keeps reporting bounded
	minSubscribeInterval     = 1 * time.Second // challenge mentions 1s/5s/30s; smaller would defeat the broadcaster cadence
	defaultIngestChannelSize = 8192            // ingest buffer — sized to absorb bursts at 1M req/s
	defaultIngestWorkers     = 4               // worker goroutines draining the ingest channel
	defaultIngestBufCap      = 1024            // initial capacity per pooled ingest buffer (steady state grows to fit)
)

// Sentinel errors. Returned by Subscribe/Shutdown so callers can branch
// without parsing strings. Wrapped (errors.Is) friendly.
var (
	ErrNilWriter      = errors.New("response_analyser: writer must not be nil")
	ErrBadInterval    = errors.New("response_analyser: interval must be a positive multiple of the base interval")
	ErrShutdown       = errors.New("response_analyser: exporter is shut down")
	ErrAlreadyShut    = errors.New("response_analyser: exporter already shut down")
)

// DataExporter is the public contract requested by the challenge.
type DataExporter interface {
	// Analyse splits content on '\n' and increments the counter for each
	// non-empty token. It MUST be safe to call from many goroutines, MUST
	// NOT block on reporting, and MUST NOT retain content past return —
	// the caller is free to reuse the buffer.
	Analyse(content []byte)

	// GetCurrentCounts returns a point-in-time snapshot of all counters.
	// Counters are not reset.
	GetCurrentCounts() map[string]uint64

	// Subscribe registers writer to receive periodic reports every interval.
	// Returns an error if the exporter is already shut down, if writer is
	// nil, or if interval is not a positive multiple of the base interval.
	Subscribe(writer io.WriteCloser, interval time.Duration) error

	// Shutdown stops the reporter, flushes a final report to every
	// subscriber, closes each subscriber's writer, and waits for the
	// reporting goroutines to exit. Returns ctx.Err() if ctx expires
	// before shutdown completes. Idempotent.
	Shutdown(ctx context.Context) error
}

// Option configures the exporter at construction time.
// The functional-options pattern lets us add knobs without breaking
// existing call sites and keeps New(...) zero-arg friendly.
type Option func(*config)

type config struct {
	shardCount    int
	baseInterval  time.Duration
	reportBufSize int

	// Ingest topology. The challenge's architecture guide asks for
	// "producer-consumer with buffered channels"; in default
	// configuration we honor that literally: Analyse copies the caller's
	// buffer into a pooled slice and pushes it onto ingestCh, where N
	// worker goroutines (ingesters) consume and increment the counter.
	//
	// WithSyncIngest disables that pipeline and counts inline on the
	// caller's goroutine — measurably faster (no channel/copy overhead)
	// but diverges from the literal spec. See README "Async vs sync"
	// for the benchmark comparison.
	syncIngest        bool
	ingestChannelSize int
	ingestWorkers     int
}

// WithShards overrides the number of counter shards. Must be a positive
// power of two; non-conforming values fall back to the default.
func WithShards(n int) Option {
	return func(c *config) {
		if n > 0 && n&(n-1) == 0 {
			c.shardCount = n
		}
	}
}

// WithBaseInterval overrides the broadcaster's tick granularity.
// Subscriber intervals must be positive multiples of this value.
func WithBaseInterval(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.baseInterval = d
		}
	}
}

// WithReportBufferSize overrides the buffered-channel depth per
// subscriber. Default (1) implements conflation — a slow subscriber
// loses intermediate snapshots but the latest is always queued.
func WithReportBufferSize(n int) Option {
	return func(c *config) {
		if n >= 1 {
			c.reportBufSize = n
		}
	}
}

// WithSyncIngest disables the async ingest pipeline. Analyse will
// increment the counter inline on the caller's goroutine instead of
// copying the buffer and pushing onto an ingest channel.
//
// This trades literal "producer-consumer with buffered channels"
// compliance for lower per-call overhead — the sync mode skips one
// memcpy and one channel send. Measured on Intel i7-13700K, Go 1.25:
// async ≈ 130-170 ns/op, sync ≈ 89 ns/op (both 0 B/op steady state).
//
// Async is the default because the challenge's architecture guide
// explicitly asks for buffered channels between hotpath and reporting.
// Sync is provided as an opt-in optimization for callers who already
// accept the trade-off (no inter-stage backpressure isolation; counter
// contention bleeds into the caller's p99).
func WithSyncIngest() Option {
	return func(c *config) {
		c.syncIngest = true
	}
}

// WithIngestChannelSize sets the buffered capacity of the ingest
// channel used in async mode. A larger buffer absorbs bursts but pins
// more memory. No-op in sync mode.
func WithIngestChannelSize(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.ingestChannelSize = n
		}
	}
}

// WithIngestWorkers sets the number of goroutines consuming the ingest
// channel in async mode. More workers help drain a deep buffer but add
// contention on the channel's internal mutex. No-op in sync mode.
func WithIngestWorkers(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.ingestWorkers = n
		}
	}
}

// exporter is the concrete DataExporter. Field layout intent:
//
//   - counter is read-only after construction (the *counter doesn't
//     change), so it needs no further synchronization at this level —
//     internal synchronization is the shard's job.
//
//   - subs and the broadcaster goroutine guard concurrent Subscribe /
//     Shutdown / broadcaster operations under subsMu.
//
//   - closed (CAS) and done (chan) make Shutdown idempotent and let the
//     broadcaster and the subscribers learn about shutdown without
//     holding subsMu.
type exporter struct {
	cfg config

	counter *counter
	pool    sync.Pool // snapshot map[string]uint64 pool: broadcaster local snapshot AND per-subscriber deep-copies

	// subs is published as an atomic.Pointer so the broadcaster reads
	// the slice lock-free on every tick. subsMu serializes only the
	// rare writers (Subscribe / Shutdown) against each other so that a
	// Subscribe racing with Shutdown either gets ErrShutdown or gets
	// flushed by Shutdown's final pass.
	subsMu sync.Mutex
	subs   atomic.Pointer[[]*subscriber]

	// dueBuf is broadcaster-local scratch reused across ticks to avoid
	// re-allocating the "who is due this tick" slice. Touched only from
	// the broadcaster goroutine, so it needs no synchronization.
	dueBuf []*subscriber

	closed          atomic.Bool   // set once via CAS by Shutdown
	done            chan struct{} // closed by Shutdown to signal goroutines
	broadcasterDone chan struct{} // closed by the broadcaster on exit; Shutdown waits on it before touching subscriber channels
	wg              sync.WaitGroup

	// Async ingest pipeline (default mode). nil/zero in sync mode.
	ingestCh    chan *[]byte   // buffered channel: producer (Analyse) → consumers (ingesters)
	ingestPool  sync.Pool      // *[]byte pool — reuses the buffer between Analyse calls so the copy doesn't allocate
	ingestersWg sync.WaitGroup // tracks the ingester goroutines so Shutdown can wait for them to drain before final-flushing subscribers
	inflight    atomic.Int64   // outstanding items between Analyse-send and ingester-apply; lets Flush() wait for read-after-write
}

// snapshotMapPool reuses the map[string]uint64 we hand to the broadcaster's
// per-tick snapshot. Out of the hot path — Analyse never touches it —
// but it keeps the reporter side off the GC under steady state.
//
// Pooled directly (not via sync.Pool) because maps are already reference
// types and we keep at most one per exporter via the same field.
// (We use exporter.pool which IS a sync.Pool of map[string]uint64.)

// New constructs a DataExporter. Reporting is OFF until at least one
// subscriber registers; the broadcaster goroutine starts in New so that
// shutdown semantics are uniform regardless of subscriber count.
//
// In default (async) mode, New also spawns cfg.ingestWorkers ingester
// goroutines and the buffered ingest channel. They keep running for
// the lifetime of the exporter; Shutdown drains the channel and waits
// for them.
func New(opts ...Option) DataExporter {
	cfg := config{
		shardCount:        defaultShardCount,
		baseInterval:      defaultBaseInterval,
		reportBufSize:     defaultReportBufSize,
		ingestChannelSize: defaultIngestChannelSize,
		ingestWorkers:     defaultIngestWorkers,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	e := &exporter{
		cfg:             cfg,
		counter:         newCounter(cfg.shardCount),
		done:            make(chan struct{}),
		broadcasterDone: make(chan struct{}),
	}
	e.pool = sync.Pool{
		New: func() any { return make(map[string]uint64, 64) },
	}

	if !cfg.syncIngest {
		e.ingestCh = make(chan *[]byte, cfg.ingestChannelSize)
		e.ingestPool = sync.Pool{
			New: func() any {
				b := make([]byte, 0, defaultIngestBufCap)
				return &b
			},
		}
		e.ingestersWg.Add(cfg.ingestWorkers)
		for i := 0; i < cfg.ingestWorkers; i++ {
			e.wg.Go(func() {
				defer e.ingestersWg.Done()
				e.runIngester()
			})
		}
	}

	e.wg.Go(func() {
		defer close(e.broadcasterDone)
		e.runBroadcaster()
	})
	return e
}

// Analyse is the public hot-path entry point.
//
// In default (async) mode it copies content into a pooled buffer and
// pushes a pointer onto the ingest channel — implementing the
// "producer-consumer with buffered channels" pattern the challenge's
// architecture guide asks for. The actual counting happens in the
// ingester goroutines.
//
// In sync mode (opt-in via WithSyncIngest) it counts inline on the
// caller's goroutine — measurably faster but skips the channel layer.
// See README "Async vs sync" for the trade-off and benchmark data.
//
// After shutdown Analyse is a no-op. The signature returns nothing, so
// logging/panicking on the hot path would be the wrong call.
func (e *exporter) Analyse(content []byte) {
	if e.closed.Load() {
		return
	}
	if len(content) == 0 {
		return
	}
	if e.cfg.syncIngest {
		e.analyseSync(content)
		return
	}
	e.analyseAsync(content)
}

// analyseAsync — default mode. Copies the caller's slice into a
// pool-recycled buffer and sends a pointer over the ingest channel.
// In steady state both the buffer reuse and the pointer send are
// allocation-free; the copy is a memcpy. The select also watches
// e.done so a shutdown that fires mid-call doesn't leak the buffer.
//
// inflight is incremented before the send and decremented in
// ingestApply — pair of atomics that lets Flush() wait for read-after-
// write consistency without changing the public interface.
func (e *exporter) analyseAsync(content []byte) {
	bp := e.ingestPool.Get().(*[]byte)
	*bp = append((*bp)[:0], content...)
	e.inflight.Add(1)
	select {
	case e.ingestCh <- bp:
	case <-e.done:
		e.ingestPool.Put(bp)
		e.inflight.Add(-1)
	}
}

// analyseSync — opt-in mode. Single-pass scan via bytes.IndexByte
// (SIMD-accelerated on amd64/arm64), no copy, no channel send. The
// counter.add fast path is allocation-free for known keys.
func (e *exporter) analyseSync(content []byte) {
	for len(content) > 0 {
		i := bytes.IndexByte(content, '\n')
		if i < 0 {
			if len(content) > 0 {
				e.counter.shardFor(content).add(content)
			}
			return
		}
		if i > 0 {
			tok := content[:i]
			e.counter.shardFor(tok).add(tok)
		}
		content = content[i+1:]
	}
}

// GetCurrentCounts returns a fresh snapshot map. The map is owned by
// the caller — we don't reuse it from the pool because the contract
// allows the caller to retain it.
//
// In async mode, GetCurrentCounts reflects counts that have already
// been applied by the ingester workers. Items still queued in the
// ingest channel are not yet visible — call Flush first if you need
// read-after-write consistency.
func (e *exporter) GetCurrentCounts() map[string]uint64 {
	snap := make(map[string]uint64, e.counter.approxSize())
	e.counter.snapshot(snap)
	return snap
}

// Flush blocks until every item that Analyse has accepted has been
// applied to the counter. No-op in sync mode (every Analyse already
// completed its increment inline before returning).
//
// Not part of DataExporter (the challenge's required interface) — call
// via *exporter or assert it from the returned value. This is the
// async pipeline's read-after-write barrier; callers and tests that
// need to read counts immediately after Analyse should use it.
//
// Implementation is a relaxed spin on the inflight counter; under
// contention runtime.Gosched yields the P so we don't busy-loop a CPU.
func (e *exporter) Flush() {
	if e.cfg.syncIngest {
		return
	}
	for e.inflight.Load() > 0 {
		runtime.Gosched()
	}
}

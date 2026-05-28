package response_analyser

import (
	"bytes"
	"context"
	"errors"
	"io"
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
	pool    sync.Pool // we keep a per-exporter snapshot map pool, see snapshotMapPool below

	subsMu sync.Mutex
	subs   []*subscriber

	closed atomic.Bool   // set once via CAS by Shutdown
	done   chan struct{} // closed by Shutdown to signal goroutines
	wg     sync.WaitGroup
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
func New(opts ...Option) DataExporter {
	cfg := config{
		shardCount:    defaultShardCount,
		baseInterval:  defaultBaseInterval,
		reportBufSize: defaultReportBufSize,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	e := &exporter{
		cfg:     cfg,
		counter: newCounter(cfg.shardCount),
		done:    make(chan struct{}),
	}
	e.pool = sync.Pool{
		New: func() any { return make(map[string]uint64, 64) },
	}

	e.wg.Go(func() { e.runBroadcaster() })
	return e
}

// Analyse is the hot path. Single-pass scan over content using
// bytes.IndexByte (SIMD-accelerated on supported architectures) with no
// intermediate token slice and no copy. The caller's buffer is read
// only; the counter takes ownership of the bytes only on insert, where
// it allocates a fresh immutable string key.
//
// After shutdown Analyse is a no-op rather than an error — the
// challenge's signature returns nothing, and silently dropping post-
// shutdown work is the only safe option.
func (e *exporter) Analyse(content []byte) {
	if e.closed.Load() {
		return
	}
	for len(content) > 0 {
		i := bytes.IndexByte(content, '\n')
		if i < 0 {
			// Tail without a trailing newline — still a valid token.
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
func (e *exporter) GetCurrentCounts() map[string]uint64 {
	snap := make(map[string]uint64, e.counter.approxSize())
	e.counter.snapshot(snap)
	return snap
}

// Package response_analyser implements a thread-safe, zero-allocation,
// sharded string counter intended to live in the hot path of a high-
// throughput HTTP service (~1M req/s, 7ms total budget per request).
//
// # Concept
//
// Callers hand newline-delimited code blobs to Analyse. Each non-empty
// token is counted. Subscribers receive periodic snapshots over their
// own io.WriteCloser at independent intervals (e.g. 1s, 5s, 30s).
//
// # Hot-path guarantees
//
//   - Analyse parses content in place via bytes.IndexByte; no temporary
//     slice of tokens, no copy.
//   - Lookups use the m[string(b)] pattern, which the Go compiler
//     recognizes as a non-escaping conversion — the steady-state
//     increment is allocation-free.
//   - The counter is sharded (default 256, power of two) with cache-
//     line padding to avoid false sharing across CPUs.
//   - Each shard holds a sync.RWMutex + map[string]*atomic.Uint64.
//     RWMutex guards the map's *structure*; the atomic guards the
//     *cell*. Many concurrent writers can RLock and atomically
//     increment in parallel.
//   - Shard selection uses hash/maphash.Bytes — zero-alloc and
//     seeded per-process (DoS-resistant against attacker-controlled
//     codes).
//
// # Reporting
//
// A single broadcaster goroutine ticks at the base interval (default 1s).
// On each tick it determines which subscribers are due, takes one
// snapshot, copies it per subscriber, and fan-outs over a buffered
// channel of size 1 (conflation). A slow subscriber loses intermediate
// reports — never counts — and never blocks the broadcaster or other
// subscribers.
//
// # Shutdown
//
// Shutdown is idempotent (CAS). It signals the broadcaster, hands a
// final snapshot to every subscriber, closes each writer, and waits for
// the reporting goroutines to exit. Honors ctx.Err() on timeout.
//
// # Example
//
//	e := response_analyser.New()
//	defer func() {
//	    ctx, cancel := context.WithTimeout(context.Background(), time.Second)
//	    defer cancel()
//	    _ = e.Shutdown(ctx)
//	}()
//	e.Analyse([]byte("AU_ieu13\n103956\nghgqb\n10002\na012ne"))
//	counts := e.GetCurrentCounts()
package response_analyser

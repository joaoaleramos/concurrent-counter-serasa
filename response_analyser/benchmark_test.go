package response_analyser

import (
	"context"
	"testing"
)

// BenchmarkAnalyse_Async_FastPath measures the default (spec-literal)
// async ingest path: Analyse copies into a pooled buffer and sends it
// over a channel for the ingester worker to apply.
func BenchmarkAnalyse_Async_FastPath(b *testing.B) {
	e := New().(*exporter)
	defer func() { _ = e.Shutdown(nilCtx()) }()
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	// Warm the buffer pool and the counter shards.
	for i := 0; i < 1000; i++ {
		e.Analyse(blob)
	}
	e.Flush()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		e.Analyse(blob)
	}
}

// BenchmarkAnalyse_Async_Parallel measures async ingest under parallel
// producers — the real-world shape (100 goroutines competing on a
// single ingest channel).
func BenchmarkAnalyse_Async_Parallel(b *testing.B) {
	e := New().(*exporter)
	defer func() { _ = e.Shutdown(nilCtx()) }()
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	for i := 0; i < 1000; i++ {
		e.Analyse(blob)
	}
	e.Flush()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			e.Analyse(blob)
		}
	})
}

// BenchmarkAnalyse_Sync_FastPath measures the opt-in sync ingest path:
// Analyse increments the counter inline. Strictly zero-alloc and the
// fastest per-call mode (skips the channel send and the buffer copy).
func BenchmarkAnalyse_Sync_FastPath(b *testing.B) {
	e := New(WithSyncIngest()).(*exporter)
	defer func() { _ = e.Shutdown(nilCtx()) }()
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	e.Analyse(blob) // warm up

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		e.Analyse(blob)
	}
}

// BenchmarkAnalyse_Sync_Parallel measures sync ingest under parallel
// producers. Contention is distributed across the 256 sharded RWMutexes
// of the counter, so throughput scales much better than the single
// ingest-channel mutex of the async mode.
func BenchmarkAnalyse_Sync_Parallel(b *testing.B) {
	e := New(WithSyncIngest()).(*exporter)
	defer func() { _ = e.Shutdown(nilCtx()) }()
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	e.Analyse(blob) // warm up

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			e.Analyse(blob)
		}
	})
}

func BenchmarkCounterAdd_FastPath(b *testing.B) {
	c := newCounter(256)
	key := []byte("warm")
	c.shardFor(key).add(key) // warm

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		c.shardFor(key).add(key)
	}
}

func BenchmarkSnapshot(b *testing.B) {
	c := newCounter(256)
	// Seed with a realistic-ish cardinality.
	for i := 0; i < 1024; i++ {
		k := []byte{byte(i >> 8), byte(i)}
		c.shardFor(k).add(k)
	}
	snap := make(map[string]uint64, 1024)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for k := range snap {
			delete(snap, k)
		}
		c.snapshot(snap)
	}
}

// nilCtx returns a never-cancelled context for shutdown in benchmarks.
func nilCtx() context.Context { return context.Background() }

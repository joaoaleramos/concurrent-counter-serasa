package response_analyser

import (
	"context"
	"testing"
)

// BenchmarkAnalyse_FastPath measures steady-state cost of Analyse once
// all keys are warm. Expect 0 B/op, 0 allocs/op.
func BenchmarkAnalyse_FastPath(b *testing.B) {
	e := New().(*exporter)
	defer func() { _ = e.Shutdown(nilCtx()) }()
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	e.Analyse(blob) // warm up

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		e.Analyse(blob)
	}
}

// BenchmarkAnalyse_Parallel simulates 100s of goroutines hammering the
// counter — the actual hot-path shape.
func BenchmarkAnalyse_Parallel(b *testing.B) {
	e := New().(*exporter)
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

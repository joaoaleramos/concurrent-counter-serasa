package response_analyser

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestAnalyse_ChallengeExample(t *testing.T) {
	e := New().(*exporter)
	defer mustShutdown(t, e)

	e.Analyse([]byte("AU_ieu13\n103956\nghgqb\n10002\na012ne"))
	e.Flush()
	got := e.GetCurrentCounts()
	want := map[string]uint64{
		"AU_ieu13": 1,
		"103956":   1,
		"ghgqb":    1,
		"10002":    1,
		"a012ne":   1,
	}
	if !equalCounts(got, want) {
		t.Errorf("counts = %v, want %v", got, want)
	}
}

func TestAnalyse_EdgeCases(t *testing.T) {
	tests := []struct {
		name  string
		input []byte
		want  map[string]uint64
	}{
		{"nil", nil, map[string]uint64{}},
		{"empty", []byte{}, map[string]uint64{}},
		{"only newline", []byte("\n"), map[string]uint64{}},
		{"many empty tokens", []byte("\n\n\n"), map[string]uint64{}},
		{"trailing newline", []byte("a\nb\n"), map[string]uint64{"a": 1, "b": 1}},
		{"leading newline", []byte("\na"), map[string]uint64{"a": 1}},
		{"no trailing newline", []byte("only"), map[string]uint64{"only": 1}},
		{"interleaved empties", []byte("a\n\nb\n\n\nc"), map[string]uint64{"a": 1, "b": 1, "c": 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New().(*exporter)
			defer mustShutdown(t, e)
			e.Analyse(tt.input)
			e.Flush()
			if got := e.GetCurrentCounts(); !equalCounts(got, tt.want) {
				t.Errorf("counts = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAnalyse_Accumulates(t *testing.T) {
	e := New().(*exporter)
	defer mustShutdown(t, e)

	e.Analyse([]byte("a\nb\na"))
	e.Analyse([]byte("a\nc"))
	e.Flush()
	got := e.GetCurrentCounts()
	want := map[string]uint64{"a": 3, "b": 1, "c": 1}
	if !equalCounts(got, want) {
		t.Errorf("counts = %v, want %v", got, want)
	}
}

func TestAnalyse_Concurrent_ExactCounts(t *testing.T) {
	e := New().(*exporter)
	defer mustShutdown(t, e)

	const goroutines = 100
	const perG = 1_000
	keys := [][]byte{
		[]byte("AU_ieu13"),
		[]byte("103956"),
		[]byte("ghgqb"),
		[]byte("10002"),
		[]byte("a012ne"),
	}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			// Build a blob: each goroutine sends every key per iteration.
			var blob []byte
			for i, k := range keys {
				if i > 0 {
					blob = append(blob, '\n')
				}
				blob = append(blob, k...)
			}
			for i := 0; i < perG; i++ {
				e.Analyse(blob)
			}
			_ = seed
		}(g)
	}
	wg.Wait()
	e.Flush()

	got := e.GetCurrentCounts()
	expected := uint64(goroutines * perG)
	total := uint64(0)
	for _, k := range keys {
		if got[string(k)] != expected {
			t.Errorf("count[%q]=%d, want %d", k, got[string(k)], expected)
		}
		total += got[string(k)]
	}
	if total != uint64(goroutines*perG*len(keys)) {
		t.Errorf("total = %d, want %d (drift!)", total, goroutines*perG*len(keys))
	}
}

func TestAnalyse_PostShutdownIsNoop(t *testing.T) {
	e := New().(*exporter)
	mustShutdown(t, e)
	e.Analyse([]byte("a\nb")) // must not panic
	if got := e.GetCurrentCounts(); len(got) != 0 {
		t.Errorf("expected empty counts after shutdown, got %v", got)
	}
}

// TestAnalyse_Sync_FastPath_ZeroAlloc asserts the inline (opt-in) sync
// mode is exactly zero-allocation in steady state. The default (async)
// mode pays a few allocations per call when the buffer pool is under
// pressure from concurrent producers — see TestAnalyse_Async_LowAlloc.
func TestAnalyse_Sync_FastPath_ZeroAlloc(t *testing.T) {
	e := New(WithSyncIngest()).(*exporter)
	defer mustShutdown(t, e)
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	// Warm up: ensure all keys are inserted (slow path) before measurement.
	e.Analyse(blob)

	got := testing.AllocsPerRun(1000, func() {
		e.Analyse(blob)
	})
	if got != 0 {
		t.Fatalf("Analyse sync fast path allocated %.2f allocs/op, want 0", got)
	}
}

// TestAnalyse_Async_LowAlloc characterizes (not asserts exact) the
// async mode allocation profile. After warm-up the typical observation
// is 0 allocs/op in steady state, but transient pool pressure or GC
// cycles can occasionally allocate a buffer (sync.Pool drains on GC).
// We tolerate up to 1 alloc/op on average — anything beyond that is a
// regression.
func TestAnalyse_Async_LowAlloc(t *testing.T) {
	e := New().(*exporter) // default = async
	defer mustShutdown(t, e)
	blob := []byte("AU_ieu13\n103956\nghgqb\n10002\na012ne")
	// Generous warm-up so the ingest buffer pool and the counter shards
	// are both warm.
	for i := 0; i < 10_000; i++ {
		e.Analyse(blob)
	}
	e.Flush()

	got := testing.AllocsPerRun(1000, func() {
		e.Analyse(blob)
	})
	if got > 1.0 {
		t.Fatalf("Analyse async path allocated %.2f allocs/op, want ≤ 1.0", got)
	}
	t.Logf("async Analyse: %.3f allocs/op (steady state)", got)
}

func TestNew_OptionsValidation(t *testing.T) {
	// Bad options should fall back to defaults rather than panic.
	e := New(
		WithShards(0),
		WithShards(3),  // not a power of two
		WithBaseInterval(-time.Second),
		WithReportBufferSize(0),
	).(*exporter)
	defer mustShutdown(t, e)

	if e.cfg.shardCount != defaultShardCount {
		t.Errorf("shardCount=%d, want default %d", e.cfg.shardCount, defaultShardCount)
	}
	if e.cfg.baseInterval != defaultBaseInterval {
		t.Errorf("baseInterval=%v, want default %v", e.cfg.baseInterval, defaultBaseInterval)
	}
	if e.cfg.reportBufSize != defaultReportBufSize {
		t.Errorf("reportBufSize=%d, want default %d", e.cfg.reportBufSize, defaultReportBufSize)
	}
}

func TestGetCurrentCounts_Independent(t *testing.T) {
	e := New().(*exporter)
	defer mustShutdown(t, e)
	e.Analyse([]byte("a"))
	e.Flush()
	snap := e.GetCurrentCounts()
	// Mutating the snapshot must not affect the exporter's state.
	snap["a"] = 9_999
	snap["zzz"] = 1
	again := e.GetCurrentCounts()
	if again["a"] != 1 {
		t.Errorf("snapshot leaked into state: a=%d", again["a"])
	}
	if _, ok := again["zzz"]; ok {
		t.Errorf("snapshot leaked into state: zzz present")
	}
}

// equalCounts compares two count maps by content.
func equalCounts(a, b map[string]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// mustShutdown shuts the exporter down with a short timeout and fails
// the test on a non-ErrAlreadyShut error.
func mustShutdown(t *testing.T, e DataExporter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil && err != ErrAlreadyShut {
		t.Fatalf("Shutdown: %v", err)
	}
}

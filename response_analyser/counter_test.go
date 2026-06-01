package response_analyser

import (
	"sync"
	"testing"
)

func TestCounter_AddAndSnapshot(t *testing.T) {
	c := newCounter(16)
	codes := []string{"a", "b", "a", "c", "a", "b"}
	for _, code := range codes {
		c.shardFor([]byte(code)).add([]byte(code))
	}
	snap := make(map[string]uint64, 4)
	c.snapshot(snap)
	want := map[string]uint64{"a": 3, "b": 2, "c": 1}
	if len(snap) != len(want) {
		t.Fatalf("snapshot size = %d, want %d (snap=%v)", len(snap), len(want), snap)
	}
	for k, v := range want {
		if snap[k] != v {
			t.Errorf("snap[%q]=%d, want %d", k, snap[k], v)
		}
	}
}

func TestCounter_SnapshotDoesNotReset(t *testing.T) {
	c := newCounter(8)
	c.shardFor([]byte("x")).add([]byte("x"))
	c.shardFor([]byte("x")).add([]byte("x"))
	first := make(map[string]uint64)
	c.snapshot(first)
	second := make(map[string]uint64)
	c.snapshot(second)
	if first["x"] != 2 || second["x"] != 2 {
		t.Fatalf("snapshot mutated state: first=%v second=%v", first, second)
	}
}

func TestCounter_ConcurrentAdd(t *testing.T) {
	const goroutines = 128
	const perG = 5_000
	c := newCounter(64)
	keys := []string{"alpha", "beta", "gamma", "delta", "AU_ieu13", "103956"}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				k := keys[i%len(keys)]
				c.shardFor([]byte(k)).add([]byte(k))
			}
		}()
	}
	wg.Wait()

	snap := make(map[string]uint64)
	c.snapshot(snap)
	// Each goroutine cycles keys via keys[i%len(keys)]. With perG not a
	// multiple of len(keys), keys at lower indices receive one extra hit
	// per goroutine. The invariants we care about are exact totals (no
	// lost counts) and even-ish distribution (each key got at least
	// goroutines*(perG/len(keys)) hits).
	floorPerKey := uint64(goroutines * (perG / len(keys)))
	totalGot := uint64(0)
	for _, k := range keys {
		if snap[k] < floorPerKey {
			t.Errorf("snap[%q]=%d, want at least %d", k, snap[k], floorPerKey)
		}
		totalGot += snap[k]
	}
	expectedTotal := uint64(goroutines * perG)
	if totalGot != expectedTotal {
		t.Errorf("total counts = %d, want %d (lost count!)", totalGot, expectedTotal)
	}
}

func TestCounter_ShardFor_StableForSameKey(t *testing.T) {
	c := newCounter(32)
	key := []byte("AU_ieu13")
	first := c.shardFor(key)
	for i := 0; i < 100; i++ {
		if c.shardFor(key) != first {
			t.Fatalf("shardFor not stable for key %q", key)
		}
	}
}

func TestCounter_FastPathIsZeroAlloc(t *testing.T) {
	c := newCounter(16)
	key := []byte("warm-key")
	c.shardFor(key).add(key) // warm up: insert is the slow path

	got := testing.AllocsPerRun(1000, func() {
		c.shardFor(key).add(key)
	})
	if got != 0 {
		t.Fatalf("fast-path add allocated %.2f allocs/op, want 0", got)
	}
}

package response_analyser

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
)

// cacheLineBytes is the typical L1 cache line size on x86_64 and arm64.
// Padding each shard to this size prevents false sharing between adjacent
// shards: without it, two unrelated shards could land in the same line and
// each write would invalidate the other shard's cache copy, killing the
// scalability we get from sharding in the first place.
const cacheLineBytes = 64

// shard owns a partition of the key space.
//
// Two orthogonal synchronization layers:
//
//   - mu (sync.RWMutex) protects the *structure* of m. Reads (lookups for
//     existing keys, the steady-state hot path) take RLock and run in
//     parallel across goroutines. Writes (inserts of new keys, rare after
//     warm-up) take Lock.
//
//   - The *atomic.Uint64 stored as the value protects the *cell*. Multiple
//     goroutines holding the shared RLock can all be in m[k].Add(1) at the
//     same time without racing, because the increment is atomic. Without
//     the atomic we would need an exclusive Lock for every increment and
//     RWMutex would buy us nothing.
//
// _pad keeps each shard on its own cache line.
type shard struct {
	mu sync.RWMutex              // 24B on 64-bit (state + writerSem + readerSem + readerCount + readerWait)
	m  map[string]*atomic.Uint64 // 8B (map is a pointer to runtime.hmap)
	_  [cacheLineBytes - 32]byte // pad to one full cache line (24+8+32 = 64)
	_  [cacheLineBytes]byte      // belt: forces the next shard to start on the next line
}

// counter is a fixed-size array of shards plus a maphash seed.
//
// We pick shardCount as a power of two so we can index with a bitmask
// (cheaper than modulo) and we keep the array inline (not []shard) so
// the shards are contiguous in memory and addressing one is a single
// add+shift, with no pointer chase.
type counter struct {
	shards    []shard
	shardMask uint64
	seed      maphash.Seed
}

// newCounter allocates a counter with shardCount partitions.
// shardCount must be a power of two; callers in this package guarantee that.
func newCounter(shardCount int) *counter {
	c := &counter{
		shards:    make([]shard, shardCount),
		shardMask: uint64(shardCount - 1),
		seed:      maphash.MakeSeed(),
	}
	for i := range c.shards {
		c.shards[i].m = make(map[string]*atomic.Uint64)
	}
	return c
}

// shardFor returns the shard that owns key b.
//
// maphash.Bytes is zero-allocation (it hashes the []byte directly, never
// going through a string conversion) and seeded per-process, which removes
// the algorithmic-complexity attack surface that a fixed hash would have
// — relevant because the codes come from an external source.
func (c *counter) shardFor(b []byte) *shard {
	h := maphash.Bytes(c.seed, b)
	return &c.shards[h&c.shardMask]
}

// add increments the counter for code by 1.
//
// This is the hot path. The fast path (key already present) is:
//
//	RLock → lookup → atomic Add → RUnlock
//
// and is zero-allocation. The lookup uses the m[string(b)] pattern: the
// Go compiler recognizes that the string is only used to index the map
// and never escapes, so it elides the []byte→string copy. Two invariants
// keep this optimization valid and they're easy to break by accident:
//
//  1. The string conversion must be syntactically inline at the map index
//     expression. Hoisting it into a local (`s := string(b); m[s]`) makes
//     the string escape and allocates.
//  2. The []byte must not be aliased into the map as a key on insert;
//     instead we do `m[string(code)] = v` so the runtime allocates a
//     proper, immutable string for storage. The caller's buffer may be
//     reused after Analyse returns.
//
// The slow path (new key) takes the exclusive Lock, double-checks under
// the write lock to handle the race where two goroutines miss in the
// fast path concurrently, and inserts.
func (s *shard) add(code []byte) {
	s.mu.RLock()
	if v, ok := s.m[string(code)]; ok { // zero-alloc lookup — do NOT hoist string(code)
		v.Add(1)
		s.mu.RUnlock()
		return
	}
	s.mu.RUnlock()

	s.mu.Lock()
	// Double-check: another goroutine may have inserted while we were
	// upgrading from RLock to Lock.
	if v, ok := s.m[string(code)]; ok {
		v.Add(1)
		s.mu.Unlock()
		return
	}
	v := new(atomic.Uint64)
	v.Store(1)
	s.m[string(code)] = v // string(code) here is a real allocation — intentional, this is the insert
	s.mu.Unlock()
}

// snapshot returns a point-in-time copy of all counters across all shards.
// Counters are read atomically; locks are held only briefly per shard.
// Counters are NOT reset — GetCurrentCounts is monotonic by contract.
//
// snap is the destination map provided by the caller so the allocation
// is visible at the call site (helpful when stacking snapshots from the
// broadcaster — we can size it once).
func (c *counter) snapshot(snap map[string]uint64) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		for k, v := range s.m {
			snap[k] = v.Load()
		}
		s.mu.RUnlock()
	}
}

// approxSize returns a best-effort estimate of the total number of
// distinct codes across all shards. Used to pre-size snapshot maps in
// the reporter to keep the snapshot allocation off the steady state.
//
// It is racy by design — the count can change between shards — but a
// slight over- or under-estimate just changes one map growth, never
// correctness.
func (c *counter) approxSize() int {
	n := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		n += len(s.m)
		s.mu.RUnlock()
	}
	return n
}

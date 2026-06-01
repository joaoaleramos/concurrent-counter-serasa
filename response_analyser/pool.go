package response_analyser

import "sync"

// maxPooledBuf is the upper bound for a buffer that we return to the pool.
// Past this size we drop the buffer on Put so a single oversize report
// (e.g. a large key space at a moment of peak cardinality) doesn't pin
// memory in the pool indefinitely.
const maxPooledBuf = 1 << 20 // 1 MiB

// reportBufPool reuses byte buffers across reporting cycles to keep
// serialization off the GC.
//
// Why *[]byte and not []byte:
//
// sync.Pool stores values of type interface{}. Putting a []byte (a slice
// header, three words) into an interface requires boxing those words on
// the heap — every Put would allocate. *[]byte boxes only the pointer,
// which is one word and lives inline in the interface, so Put is truly
// allocation-free. This is a well-known Go gotcha and the standard
// workaround.
var reportBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// getReportBuf returns a buffer with len=0 and capacity reused from the pool.
func getReportBuf() *[]byte {
	bp := reportBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

// putReportBuf returns a buffer to the pool. Buffers larger than
// maxPooledBuf are dropped to bound pool memory usage.
func putReportBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) > maxPooledBuf {
		return
	}
	reportBufPool.Put(bp)
}

// maxPooledKeys bounds the keys-slice pool the same way buffer pool is
// bounded: a one-time peak in cardinality shouldn't pin large slices
// forever.
const maxPooledKeys = 1 << 16 // 65,536 keys

// reportKeysPool reuses []string slices for the keys slice we materialize
// in serializeReport. Each report tick we sort the snapshot's keys to
// produce deterministic output; without a pool, that's one make([]string)
// per report per subscriber.
//
// This is the second pooled object type — the buffer pool covers the
// rendered byte output; this pool covers the intermediate keys slice.
// Both are off-hotpath but together they hold all of report-tick's
// per-cycle allocations to zero in steady state.
//
// Same *[]string-vs-[]string trick as reportBufPool: pointer is one word,
// fits inline in interface; raw slice header is three words and would
// box on Put.
var reportKeysPool = sync.Pool{
	New: func() any {
		s := make([]string, 0, 64)
		return &s
	},
}

// getReportKeys returns a *[]string with len=0 and capacity reused.
func getReportKeys() *[]string {
	sp := reportKeysPool.Get().(*[]string)
	*sp = (*sp)[:0]
	return sp
}

// putReportKeys returns a keys slice to the pool. Slices larger than
// maxPooledKeys are dropped to bound steady-state pool memory.
// Important: we reset to length 0 BEFORE putting back so the pool
// doesn't pin references to the previous report's string keys
// (preventing the old snapshot map from being GC'd).
func putReportKeys(sp *[]string) {
	if sp == nil {
		return
	}
	if cap(*sp) > maxPooledKeys {
		return
	}
	*sp = (*sp)[:0]
	reportKeysPool.Put(sp)
}

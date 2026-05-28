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

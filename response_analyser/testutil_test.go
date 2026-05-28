package response_analyser

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// bufWriter is a thread-safe io.WriteCloser used by tests as a fake
// subscriber sink. Writes append to an internal buffer; Close is
// idempotent and recorded.
type bufWriter struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	closed    atomic.Bool
	closeErr  error
	writeErr  error
	writeHook func([]byte)
}

func newBufWriter() *bufWriter { return &bufWriter{} }

func (w *bufWriter) Write(p []byte) (int, error) {
	if w.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	if w.writeHook != nil {
		w.writeHook(p)
	}
	return w.buf.Write(p)
}

func (w *bufWriter) Close() error {
	w.closed.Store(true)
	return w.closeErr
}

func (w *bufWriter) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	b := make([]byte, w.buf.Len())
	copy(b, w.buf.Bytes())
	return b
}

func (w *bufWriter) Closed() bool { return w.closed.Load() }

// errWriter always errors on Write — used to assert resilience.
type errWriter struct {
	closed atomic.Bool
	err    error
}

func newErrWriter() *errWriter { return &errWriter{err: errors.New("boom")} }

func (e *errWriter) Write([]byte) (int, error) { return 0, e.err }
func (e *errWriter) Close() error              { e.closed.Store(true); return nil }
func (e *errWriter) Closed() bool              { return e.closed.Load() }

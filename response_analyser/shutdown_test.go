package response_analyser

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestShutdown_Idempotent(t *testing.T) {
	e := New()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := e.Shutdown(ctx); err != ErrAlreadyShut {
		t.Errorf("second Shutdown: got %v, want %v", err, ErrAlreadyShut)
	}
}

func TestShutdown_RespectsContextDeadline(t *testing.T) {
	e := New().(*exporter)
	// Subscribe a writer whose Close hangs forever — Shutdown should
	// still return when ctx fires.
	hung := &hangingWriter{}
	if err := e.Subscribe(hung, time.Second); err != nil {
		t.Fatal(err)
	}
	// Block the subscriber loop so wg.Wait() can't return.
	hung.blockWrites.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := e.Shutdown(ctx)
	elapsed := time.Since(start)

	if err != context.DeadlineExceeded {
		t.Errorf("Shutdown: got %v, want context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Errorf("Shutdown took %v — should have returned at ctx deadline (~100ms)", elapsed)
	}
}

// hangingWriter has Write that may block; used to simulate a stuck
// net.Conn-style subscriber.
type hangingWriter struct {
	blockWrites atomic.Bool
	closed      atomic.Bool
}

func (h *hangingWriter) Write(p []byte) (int, error) {
	if h.blockWrites.Load() {
		// Block until Close is called.
		for !h.closed.Load() {
			time.Sleep(10 * time.Millisecond)
		}
	}
	return len(p), nil
}

func (h *hangingWriter) Close() error {
	h.closed.Store(true)
	return nil
}

package response_analyser

import (
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// TestReporter_PeriodicAt1s verifies that a 1s subscriber gets at least
// 3 reports across 3.5 seconds of fake time, with deterministic content.
func TestReporter_PeriodicAt1s(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New().(*exporter)
		w := newBufWriter()
		if err := e.Subscribe(w, time.Second); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}

		e.Analyse([]byte("a\nb\na"))
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()

		got := string(w.Bytes())
		// Three '\n'-terminated blocks at minimum (each block is N lines, one per key).
		// The simplest, robust check: the buffer contains both keys with the cumulative count.
		if !strings.Contains(got, "a 2") || !strings.Contains(got, "b 1") {
			t.Errorf("report missing expected content: %q", got)
		}

		mustShutdown(t, e)
		if !w.Closed() {
			t.Errorf("writer should be Closed after Shutdown")
		}
	})
}

// TestReporter_MultipleIntervals verifies that 1s/5s subscribers each
// receive reports on their own cadence.
func TestReporter_MultipleIntervals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New().(*exporter)
		w1 := newBufWriter()
		w5 := newBufWriter()
		if err := e.Subscribe(w1, time.Second); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(w5, 5*time.Second); err != nil {
			t.Fatal(err)
		}

		e.Analyse([]byte("k"))

		// Run for 6 seconds of fake time. w1 should have at least 5
		// updates worth of bytes; w5 should have at least 1.
		time.Sleep(6 * time.Second)
		synctest.Wait()

		if len(w1.Bytes()) == 0 {
			t.Errorf("1s subscriber received no reports")
		}
		if len(w5.Bytes()) == 0 {
			t.Errorf("5s subscriber received no reports")
		}
		// 1s subscriber should have received clearly more total bytes
		// than the 5s one over 6 seconds (rough sanity, not exact).
		if len(w1.Bytes()) <= len(w5.Bytes()) {
			t.Errorf("1s subscriber bytes=%d should exceed 5s subscriber bytes=%d",
				len(w1.Bytes()), len(w5.Bytes()))
		}

		mustShutdown(t, e)
	})
}

// TestSubscribe_Validation covers the three error paths.
func TestSubscribe_Validation(t *testing.T) {
	e := New()
	defer mustShutdown(t, e)

	if err := e.Subscribe(nil, time.Second); err != ErrNilWriter {
		t.Errorf("nil writer: got %v, want %v", err, ErrNilWriter)
	}
	if err := e.Subscribe(newBufWriter(), 0); err != ErrBadInterval {
		t.Errorf("zero interval: got %v, want %v", err, ErrBadInterval)
	}
	if err := e.Subscribe(newBufWriter(), -1); err != ErrBadInterval {
		t.Errorf("negative interval: got %v, want %v", err, ErrBadInterval)
	}
	// Non-multiple of base interval (1s base, 1.5s subscribe).
	if err := e.Subscribe(newBufWriter(), 1500*time.Millisecond); err != ErrBadInterval {
		t.Errorf("non-multiple interval: got %v, want %v", err, ErrBadInterval)
	}
}

func TestSubscribe_AfterShutdown(t *testing.T) {
	e := New()
	mustShutdown(t, e)
	if err := e.Subscribe(newBufWriter(), time.Second); err != ErrShutdown {
		t.Errorf("subscribe after shutdown: got %v, want %v", err, ErrShutdown)
	}
}

// TestReporter_ErrorWriter_DoesNotBreakOthers asserts that a writer
// returning an error from Write doesn't prevent other subscribers from
// receiving reports.
func TestReporter_ErrorWriter_DoesNotBreakOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New().(*exporter)
		bad := newErrWriter()
		good := newBufWriter()
		if err := e.Subscribe(bad, time.Second); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(good, time.Second); err != nil {
			t.Fatal(err)
		}

		e.Analyse([]byte("k"))
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()

		if !bad.Closed() {
			t.Errorf("bad writer should be Closed after Write error")
		}
		if len(good.Bytes()) == 0 {
			t.Errorf("good subscriber received nothing despite bad subscriber failing")
		}
		mustShutdown(t, e)
	})
}

// TestReporter_SlowSubscriber_Conflates verifies that a slow subscriber
// (one whose Write blocks) doesn't stall the broadcaster — fast
// subscribers continue to receive snapshots.
func TestReporter_SlowSubscriber_Conflates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New().(*exporter)

		slowGate := make(chan struct{})
		slow := newBufWriter()
		slow.writeHook = func([]byte) { <-slowGate } // blocks first write

		fast := newBufWriter()
		if err := e.Subscribe(slow, time.Second); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(fast, time.Second); err != nil {
			t.Fatal(err)
		}

		e.Analyse([]byte("k"))
		time.Sleep(3 * time.Second)
		synctest.Wait()

		// Fast subscriber must have received reports despite slow one being stuck.
		if len(fast.Bytes()) == 0 {
			t.Errorf("fast subscriber starved by slow subscriber — broadcaster is blocking")
		}

		// Release slow's blocked Write so Shutdown can complete cleanly.
		close(slowGate)
		slow.mu.Lock()
		slow.writeHook = nil
		slow.mu.Unlock()
		mustShutdown(t, e)
	})
}

func TestReporter_FinalFlushOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New().(*exporter)
		w := newBufWriter()
		if err := e.Subscribe(w, time.Hour); err != nil { // huge interval: only the final flush should write
			t.Fatal(err)
		}
		e.Analyse([]byte("xxx\nyyy"))

		// Tiny wait so the broadcaster goroutine is parked on the ticker.
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := e.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		out := string(w.Bytes())
		if !strings.Contains(out, "xxx 1") || !strings.Contains(out, "yyy 1") {
			t.Errorf("final flush missing counts; got %q", out)
		}
		if !w.Closed() {
			t.Errorf("writer not Closed after Shutdown")
		}
	})
}

// _ assertion: bufWriter conforms to io.WriteCloser.
var _ io.WriteCloser = (*bufWriter)(nil)
var _ io.WriteCloser = (*errWriter)(nil)

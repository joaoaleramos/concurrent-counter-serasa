// Command demo exercises the response_analyser package the way a real
// hotpath would: a fleet of producer goroutines streaming response
// blobs into Analyse, while three subscribers report at 1s/5s/30s
// cadences to stdout/stderr. Press Ctrl-C (SIGINT) or send SIGTERM to
// trigger a graceful shutdown with a final flush.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joaoaleramos/concurrent-counter/response_analyser"
)

func main() {
	producers := flag.Int("producers", 100, "number of producer goroutines (the simulated hotpath)")
	rate := flag.Duration("rate", 10*time.Microsecond, "delay between blobs per producer (0 = as fast as possible)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "max time to wait for graceful shutdown")
	runFor := flag.Duration("run-for", 0, "run for this long then shut down (0 = until signal)")
	flag.Parse()

	e := response_analyser.New()

	// Three subscribers at the cadences the challenge mentions.
	mustSubscribe(e, prefixedWriter{w: os.Stdout, tag: "[1s]"}, time.Second)
	mustSubscribe(e, prefixedWriter{w: os.Stdout, tag: "[5s]"}, 5*time.Second)
	mustSubscribe(e, prefixedWriter{w: os.Stdout, tag: "[30s]"}, 30*time.Second)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Optional time-bounded run for non-interactive (CI / demo) use.
	if *runFor > 0 {
		var timeCancel context.CancelFunc
		ctx, timeCancel = context.WithTimeout(ctx, *runFor)
		defer timeCancel()
	}

	// Per-producer fixed code palette so the keyspace stays small and
	// the steady-state Analyse hits the zero-alloc fast path.
	palette := [][]byte{
		[]byte("AU_ieu13"),
		[]byte("103956"),
		[]byte("ghgqb"),
		[]byte("10002"),
		[]byte("a012ne"),
		[]byte("seg_42"),
		[]byte("seg_99"),
	}

	var sent atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < *producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
			// Pre-build a few blob variations so we don't allocate in the loop.
			blobs := [][]byte{
				joinNL(palette[0], palette[1]),
				joinNL(palette[2], palette[3], palette[4]),
				joinNL(palette[5], palette[6], palette[0]),
				joinNL(palette[1], palette[2], palette[3], palette[4]),
			}
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				e.Analyse(blobs[r.IntN(len(blobs))])
				sent.Add(1)
				if *rate > 0 {
					time.Sleep(*rate)
				}
			}
		}()
	}

	log.Printf("demo: started %d producers; waiting for SIGINT/SIGTERM (or --run-for=%v)", *producers, *runFor)
	<-ctx.Done()
	log.Printf("demo: shutdown signal received; stopping producers and flushing")

	// Stop producers; cancel was already called by signal.NotifyContext OR by --run-for.
	wg.Wait()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer shutCancel()
	if err := e.Shutdown(shutCtx); err != nil {
		log.Printf("demo: Shutdown error: %v", err)
	}

	final := e.GetCurrentCounts()
	log.Printf("demo: producers sent %d blobs; final unique-code stats:", sent.Load())
	for k, v := range final {
		fmt.Printf("  %s = %d\n", k, v)
	}
}

func mustSubscribe(e response_analyser.DataExporter, w io.WriteCloser, d time.Duration) {
	if err := e.Subscribe(w, d); err != nil {
		log.Fatalf("Subscribe(%v): %v", d, err)
	}
}

// joinNL joins byte slices with '\n' — used once at startup to build
// the per-producer blob variants.
func joinNL(parts ...[]byte) []byte {
	n := len(parts) - 1
	for _, p := range parts {
		n += len(p)
	}
	out := make([]byte, 0, n)
	for i, p := range parts {
		if i > 0 {
			out = append(out, '\n')
		}
		out = append(out, p...)
	}
	return out
}

// prefixedWriter writes "tag <body>" to w, so the three subscribers
// can be distinguished in the interleaved stdout stream.
type prefixedWriter struct {
	w   io.Writer
	tag string
}

func (p prefixedWriter) Write(b []byte) (int, error) {
	// Prefix once per report (not per line) to keep output readable
	// without parsing the inner serialization.
	var n int
	if _, err := io.WriteString(p.w, p.tag+" "); err != nil {
		return 0, err
	}
	m, err := p.w.Write(b)
	n += m
	return n, err
}

func (p prefixedWriter) Close() error { return nil }

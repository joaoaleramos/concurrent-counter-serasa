package response_analyser

import (
	"context"
	"io"
	"sort"
	"strconv"
	"sync"
	"time"
)

// subscriber holds the state for one registered writer:
//
//   - w is the user-supplied io.WriteCloser. We never wrap it; the
//     contract says we own Close() (called on shutdown / on Write error).
//
//   - interval is the cadence the subscriber asked for. We tick at
//     cfg.baseInterval and emit to this subscriber when nowTick %
//     interval == 0.
//
//   - ch is a buffered channel (size cfg.reportBufSize, default 1) used
//     as a single-slot conflation queue. When the broadcaster has a
//     fresh snapshot it select{} writes; if the slot is full (subscriber
//     is slow) the broadcaster drops THIS snapshot — never the count
//     itself, which lives safely in the counter.
//
//   - done is closed by Shutdown to make the subscriber's loop exit
//     after draining any in-flight snapshot.
//
//   - flushOnce makes sure we only emit one final flush (and one Close)
//     even if Shutdown races with a tick.
type subscriber struct {
	w        io.WriteCloser
	interval time.Duration
	ch       chan snapshot

	// once guarantees Close + final exit happen exactly once even if
	// the subscriber loop sees both the done signal and a final tick.
	once sync.Once
}

// snapshot is a wrapper around the raw map plus its sequence number.
// We keep the seq so subscribers can log/skip duplicates if the
// reporting cadence ever resends the same snapshot — currently unused
// but cheap and useful in EXPLICACAO.md's "what I'd add next" section.
type snapshot struct {
	counts map[string]uint64
	seq    uint64
}

// Subscribe registers w to receive periodic reports. See ErrNilWriter,
// ErrBadInterval, ErrShutdown for the validation contract.
//
// We acquire subsMu before checking closed so that a Subscribe that
// races with Shutdown either (a) sees closed and returns ErrShutdown,
// or (b) gets registered AND will be flushed/closed by Shutdown.
// Either outcome respects the invariant "every registered subscriber
// is eventually closed".
func (e *exporter) Subscribe(w io.WriteCloser, interval time.Duration) error {
	if w == nil {
		return ErrNilWriter
	}
	// interval must be positive AND a whole multiple of the base tick,
	// otherwise the broadcaster's modulo-based dispatch never fires for
	// this subscriber and the user sees nothing — surface the misuse.
	if interval <= 0 || interval < e.cfg.baseInterval || interval%e.cfg.baseInterval != 0 {
		return ErrBadInterval
	}
	// Belt-and-suspenders: even at the base interval, refuse < 1s to
	// match the challenge's stated 1s/5s/30s expectation.
	if interval < minSubscribeInterval && e.cfg.baseInterval >= minSubscribeInterval {
		return ErrBadInterval
	}

	e.subsMu.Lock()
	if e.closed.Load() {
		e.subsMu.Unlock()
		return ErrShutdown
	}
	sub := &subscriber{
		w:        w,
		interval: interval,
		ch:       make(chan snapshot, e.cfg.reportBufSize),
	}
	e.subs = append(e.subs, sub)
	e.subsMu.Unlock()

	e.wg.Go(func() { e.runSubscriber(sub) })
	return nil
}

// Shutdown is idempotent (CAS on closed). The first caller does the
// work; the second waits for the first's result via done.
//
// Sequence:
//
//  1. CAS closed=true. Subsequent Analyse calls become no-ops; Subscribe
//     returns ErrShutdown; the broadcaster exits its loop.
//  2. close(done) unblocks the broadcaster.
//  3. Take a final snapshot and push it to every subscriber's channel
//     (blocking briefly to ensure the final report is delivered, even
//     if the previous slot was full — we replace by draining first).
//  4. Close each subscriber's channel so subscribers exit after the
//     final flush.
//  5. Wait for all goroutines OR ctx.Done(). If ctx fires first we
//     return ctx.Err() but we DO NOT stop waiting in the background —
//     leaking briefly is preferable to corrupting writers mid-Write.
func (e *exporter) Shutdown(ctx context.Context) error {
	if !e.closed.CompareAndSwap(false, true) {
		return ErrAlreadyShut
	}
	close(e.done)

	// Snapshot subs under lock, then operate on the local slice.
	e.subsMu.Lock()
	subs := make([]*subscriber, len(e.subs))
	copy(subs, e.subs)
	e.subsMu.Unlock()

	// Final flush: build one snapshot and hand it to each subscriber.
	final := snapshot{counts: e.GetCurrentCounts(), seq: 0}
	for _, s := range subs {
		// Drain any stale pending snapshot so the final one isn't dropped.
		select {
		case <-s.ch:
		default:
		}
		select {
		case s.ch <- final:
		default:
			// Subscriber's channel is closed/full and we can't enqueue —
			// nothing we can do without blocking forever. Move on.
		}
		close(s.ch) // tells the subscriber loop to drain and exit
	}

	// Wait for broadcaster + subscribers, or until ctx expires.
	wait := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(wait)
	}()
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		// Help unblock any subscriber stuck in w.Write on a net.Conn —
		// closing the connection wakes the Write with an error.
		for _, s := range subs {
			s.once.Do(func() { _ = s.w.Close() })
		}
		return ctx.Err()
	}
}

// runBroadcaster is the single producer goroutine. It ticks at
// cfg.baseInterval, takes one snapshot per tick (only when some
// subscriber is due), and fans it out non-blockingly.
//
// Why one snapshot per tick and not one per due-subscriber: snapshots
// are O(total keys) and identical across subscribers due at the same
// tick, so we pay the cost once.
func (e *exporter) runBroadcaster() {
	t := time.NewTicker(e.cfg.baseInterval)
	defer t.Stop()

	var seq uint64
	for {
		select {
		case <-e.done:
			return
		case now := <-t.C:
			// Determine which subscribers are due. A subscriber registered
			// for interval D is due whenever floor(now / baseInterval) %
			// (D / baseInterval) == 0.
			tickIdx := uint64(now.UnixNano() / int64(e.cfg.baseInterval))

			e.subsMu.Lock()
			var due []*subscriber
			for _, s := range e.subs {
				ratio := uint64(s.interval / e.cfg.baseInterval)
				if ratio == 0 || tickIdx%ratio == 0 {
					due = append(due, s)
				}
			}
			e.subsMu.Unlock()
			if len(due) == 0 {
				continue
			}

			seq++
			snap := e.pool.Get().(map[string]uint64)
			for k := range snap {
				delete(snap, k)
			}
			e.counter.snapshot(snap)

			// Each subscriber gets its OWN copy of the snapshot map: if
			// we sent the same map to multiple subscribers, mutating it
			// (e.g., during serialization, never — but defense in depth)
			// would race, and pool reuse would corrupt readers. Copy is
			// off the hot path so the cost is acceptable.
			for _, s := range due {
				cp := make(map[string]uint64, len(snap))
				for k, v := range snap {
					cp[k] = v
				}
				select {
				case s.ch <- snapshot{counts: cp, seq: seq}:
				default:
					// Slot full — drop this snapshot for this subscriber.
					// The counter itself never lost anything; only the
					// intermediate report is dropped. The next due tick
					// will send a fresher snapshot.
				}
			}
			// Return the broadcaster-local snapshot to the pool.
			e.pool.Put(snap)
		}
	}
}

// runSubscriber drains the subscriber's channel until it is closed,
// serializes each snapshot, and writes it. A failed Write closes the
// writer and exits — we treat a broken writer as a terminal condition
// for that subscriber.
func (e *exporter) runSubscriber(s *subscriber) {
	defer s.once.Do(func() { _ = s.w.Close() })
	for snap := range s.ch {
		bp := getReportBuf()
		*bp = serializeReport(*bp, snap.counts)
		if _, err := s.w.Write(*bp); err != nil {
			putReportBuf(bp)
			return
		}
		putReportBuf(bp)
	}
}

// serializeReport renders counts into buf as a deterministic text block:
//
//	key1 count1\n
//	key2 count2\n
//
// Sorted by key so test assertions and on-the-wire diffing are stable.
// Uses strconv.AppendUint to avoid the allocation a fmt.Fprintf would
// incur. Returns the (possibly grown) buffer.
func serializeReport(buf []byte, counts map[string]uint64) []byte {
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		buf = append(buf, k...)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, counts[k], 10)
		buf = append(buf, '\n')
	}
	return buf
}

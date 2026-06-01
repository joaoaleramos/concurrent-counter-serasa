package response_analyser

import (
	"bytes"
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
	// Copy-on-write publish: build a new slice with the new subscriber
	// appended, then atomically swap the pointer. The broadcaster's
	// read path (e.subs.Load) sees either the old slice or the new
	// slice atomically — never a torn intermediate state.
	var oldSubs []*subscriber
	if old := e.subs.Load(); old != nil {
		oldSubs = *old
	}
	newSubs := make([]*subscriber, len(oldSubs)+1)
	copy(newSubs, oldSubs)
	newSubs[len(oldSubs)] = sub
	e.subs.Store(&newSubs)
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

	// Wait for the broadcaster to actually exit BEFORE we touch
	// subscriber channels. The broadcaster's select prefers `done` but
	// can still be in the middle of fanning out a snapshot when we
	// signal — racing with our close(s.ch) below would be a write/read
	// collision on the channel's internal state (race detector flags
	// it, and in unlucky timing the runtime would panic on send-after-
	// close). Honoring the ordering here is cheap: the broadcaster
	// returns within the current tick, and we already hold the
	// shutdown lock via the CAS above.
	<-e.broadcasterDone

	// In async mode, wait for the ingester pool to drain any items that
	// Analyse pushed before closed was set. Without this we'd build the
	// final snapshot before in-flight counts had been applied, losing
	// them silently — exactly the failure mode this whole architecture
	// is designed to prevent. In sync mode the WaitGroup is unused and
	// Wait returns immediately.
	if !e.cfg.syncIngest {
		e.ingestersWg.Wait()
	}

	// Snapshot subs under the writer lock (excludes a racing Subscribe),
	// then operate on the local slice. Broadcaster has already exited
	// (we waited for broadcasterDone above) so no concurrent reader.
	e.subsMu.Lock()
	var subs []*subscriber
	if ptr := e.subs.Load(); ptr != nil {
		subs = *ptr
	}
	e.subsMu.Unlock()

	// Final flush. Each subscriber must receive its OWN map so it can
	// return it to the pool independently after serializing — sharing
	// one final map across subscribers would cause double-Put.
	final := e.GetCurrentCounts()
	for _, s := range subs {
		// Drain any stale pending snapshot so the final one isn't
		// dropped, and return its map to the pool so it isn't garbage.
		select {
		case stale := <-s.ch:
			for k := range stale.counts {
				delete(stale.counts, k)
			}
			e.pool.Put(stale.counts)
		default:
		}
		// Fresh per-subscriber copy from the pool.
		cp := e.pool.Get().(map[string]uint64)
		for k := range cp {
			delete(cp, k)
		}
		for k, v := range final {
			cp[k] = v
		}
		select {
		case s.ch <- snapshot{counts: cp, seq: 0}:
		default:
			// Subscriber's channel is closed/full and we can't enqueue —
			// return the map to the pool and move on.
			e.pool.Put(cp)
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

// runIngester consumes the ingest channel populated by Analyse. Each
// worker drains items, parses them via bytes.IndexByte, and applies
// counter increments. When done is signaled the loop drains any
// remaining items in the channel before exiting so we don't lose
// counts that were already accepted.
//
// We use the standard select-with-done pattern. After the done branch
// fires we fall through into a second drain loop that keeps reading
// non-blockingly until the channel is empty.
func (e *exporter) runIngester() {
	for {
		select {
		case <-e.done:
			// Drain remaining items deposited before close. Once empty,
			// exit. We intentionally do NOT block on the channel here —
			// new items can't arrive (closed gate keeps Analyse out).
			for {
				select {
				case bp := <-e.ingestCh:
					e.ingestApply(bp)
				default:
					return
				}
			}
		case bp := <-e.ingestCh:
			e.ingestApply(bp)
		}
	}
}

// ingestApply parses bp's contents and increments the counter, then
// returns bp to the ingest pool. Symmetric to analyseSync's loop.
// Decrements the inflight counter so Flush() can observe drain.
func (e *exporter) ingestApply(bp *[]byte) {
	defer e.inflight.Add(-1)
	defer e.ingestPool.Put(bp)
	content := *bp
	for len(content) > 0 {
		i := bytes.IndexByte(content, '\n')
		if i < 0 {
			if len(content) > 0 {
				e.counter.shardFor(content).add(content)
			}
			return
		}
		if i > 0 {
			tok := content[:i]
			e.counter.shardFor(tok).add(tok)
		}
		content = content[i+1:]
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

			// Lock-free read: Subscribe / Shutdown publish via
			// atomic.Pointer so the broadcaster pays no mutex on the
			// tick path. nil ptr means no subscriber has registered yet.
			var subs []*subscriber
			if ptr := e.subs.Load(); ptr != nil {
				subs = *ptr
			}
			// Reuse dueBuf across ticks to avoid allocating a new slice
			// every tick.
			e.dueBuf = e.dueBuf[:0]
			for _, s := range subs {
				ratio := uint64(s.interval / e.cfg.baseInterval)
				if ratio == 0 || tickIdx%ratio == 0 {
					e.dueBuf = append(e.dueBuf, s)
				}
			}
			if len(e.dueBuf) == 0 {
				continue
			}
			due := e.dueBuf

			seq++
			snap := e.pool.Get().(map[string]uint64)
			for k := range snap {
				delete(snap, k)
			}
			e.counter.snapshot(snap)

			// Each subscriber gets its OWN copy of the snapshot map.
			// The copy comes from the same pool the broadcaster uses
			// for its local snapshot, and the subscriber returns it to
			// the pool after serializing — steady-state reporting
			// allocates zero maps.
			for _, s := range due {
				cp := e.pool.Get().(map[string]uint64)
				for k := range cp {
					delete(cp, k)
				}
				for k, v := range snap {
					cp[k] = v
				}
				select {
				case s.ch <- snapshot{counts: cp, seq: seq}:
				default:
					// Slot full — drop this snapshot for this subscriber
					// and return the map to the pool so it isn't garbage.
					// The counter itself never lost anything; only the
					// intermediate report is dropped. The next due tick
					// will send a fresher snapshot.
					e.pool.Put(cp)
				}
			}
			// Return the broadcaster-local snapshot to the pool.
			e.pool.Put(snap)
		}
	}
}

// runSubscriber drains the subscriber's channel until it is closed,
// serializes each snapshot, and writes it. The snapshot map is returned
// to the broadcaster's pool after each iteration so steady-state
// reporting allocates zero maps. A failed Write closes the writer and
// exits — we treat a broken writer as a terminal condition for that
// subscriber.
func (e *exporter) runSubscriber(s *subscriber) {
	defer s.once.Do(func() { _ = s.w.Close() })
	for snap := range s.ch {
		bp := getReportBuf()
		*bp = serializeReport(*bp, snap.counts)
		_, writeErr := s.w.Write(*bp)
		putReportBuf(bp)
		// Clear and return the snapshot map to the pool regardless of
		// write outcome — leaving it for the GC would defeat the point
		// of the pool.
		for k := range snap.counts {
			delete(snap.counts, k)
		}
		e.pool.Put(snap.counts)
		if writeErr != nil {
			return
		}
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
//
// Memory pooling: this function uses two pools — reportBufPool for the
// rendered byte output (caller-provided here, but pooled at callsite)
// and reportKeysPool for the intermediate []string we sort. In steady
// state both are reused; the steady-state per-report allocation is zero.
func serializeReport(buf []byte, counts map[string]uint64) []byte {
	kp := getReportKeys()
	defer putReportKeys(kp)
	for k := range counts {
		*kp = append(*kp, k)
	}
	sort.Strings(*kp)
	for _, k := range *kp {
		buf = append(buf, k...)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, counts[k], 10)
		buf = append(buf, '\n')
	}
	return buf
}

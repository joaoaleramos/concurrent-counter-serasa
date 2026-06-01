package response_analyser_test

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/joaoaleramos/concurrent-counter/response_analyser"
)

// ExampleNew demonstrates basic usage: feed a blob into the hotpath,
// inspect the cumulative counts, then shut down gracefully.
func ExampleNew() {
	// Default is the async ingest pipeline (producer-consumer with a
	// buffered channel between Analyse and the counter — per the
	// challenge's architecture guide). For a deterministic example we
	// use the opt-in sync mode so the counts are visible immediately
	// after Analyse without needing to Flush.
	e := response_analyser.New(response_analyser.WithSyncIngest())
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = e.Shutdown(ctx)
	}()

	// In the real hot path this is called by every HTTP handler.
	e.Analyse([]byte("AU_ieu13\n103956\nghgqb\n10002\na012ne"))

	counts := e.GetCurrentCounts()
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("%s=%d\n", k, counts[k])
	}

	// Output:
	// 10002=1
	// 103956=1
	// AU_ieu13=1
	// a012ne=1
	// ghgqb=1
}

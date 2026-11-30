package metadata

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// FirstExcludedSkip answers true exactly once per table, even when the
// parser's goroutine and another reader of the same resolver race (#3369).
func TestFirstExcludedSkip_oncePerTableUnderConcurrency(t *testing.T) {
	r := NewResolverFromTablesAtExcluding(1, time.Time{}, map[string]*TableMeta{},
		map[string]string{"shop.a": ExclusionReasonNoPrimaryKey, "shop.b": ExclusionReasonNotInnoDB})
	var firstA, firstB atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r.FirstExcludedSkip("shop", "a") {
				firstA.Add(1)
			}
			if r.FirstExcludedSkip("shop", "b") {
				firstB.Add(1)
			}
		}()
	}
	wg.Wait()
	if firstA.Load() != 1 || firstB.Load() != 1 {
		t.Errorf("first answers: a=%d b=%d, want 1 each", firstA.Load(), firstB.Load())
	}
	// Names are compared exactly, as the snapshot recorded them.
	if !r.FirstExcludedSkip("SHOP", "a") {
		t.Error("a differently cased name shared the first answer of shop.a")
	}
}

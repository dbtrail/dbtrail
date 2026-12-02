//go:build integration

package consoleapp

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/streamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The main source's stream returns ErrCaptureOwnerChanged (#3393) while the
// lock still reads as held: `watch` must not end the daemon (and the console
// with it), and takes the capture back only after ownerTakenBackoff, so two
// processes that do not share the lock do not steal it back and forth.
func TestIntegrationBootStreamTakenOverWaitsForTheLock_3393(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	shortCaptureLockTimings(t)
	_, dbName := testutil.CreateTestDB(t)
	dsn := testutil.IntegrationDSN(dbName)
	backoff := ownerTakenBackoff
	ownerTakenBackoff = 3 * time.Second
	t.Cleanup(func() { ownerTakenBackoff = backoff })
	var runs atomic.Int32
	var firstAt time.Time
	run := func(ctx context.Context) error {
		if runs.Add(1) == 1 {
			firstAt = time.Now()
			return streamrun.ErrCaptureOwnerChanged
		}
		if waited := time.Since(firstAt); waited < ownerTakenBackoff {
			t.Errorf("took the capture back after %s, want at least %s", waited, ownerTakenBackoff)
		}
		<-ctx.Done()
		return nil
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runMainStreamHoldingLock(ctx, dsn, run) }()
	deadline := time.Now().Add(20 * time.Second)
	for runs.Load() < 2 {
		select {
		case err := <-done:
			t.Fatalf("the daemon's main stream ended (%v) after another run took over the capture; it must wait for the lock again", err)
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("the main stream never started again")
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Fatalf("stopped daemon: %v", err)
	}
}

package console

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

// A statement's warning does not wait on an index that stopped answering:
// the question is bounded, and after one that got no answer the next
// statements do not ask for a while (#3888).
func TestIndexHoldsAsker_3888(t *testing.T) {
	db := &sql.DB{}
	now := time.Date(2026, 12, 28, 17, 0, 0, 0, time.UTC)
	// The question runs on a goroutine of its own: what the test changes
	// under it is guarded.
	var mu sync.Mutex
	asked := 0
	var answer func(context.Context) (bool, error)
	set := func(f func(context.Context) (bool, error)) { mu.Lock(); answer = f; mu.Unlock() }
	count := func() int { mu.Lock(); defer mu.Unlock(); return asked }
	a := &indexHoldsAsker{
		now: func() time.Time { return now },
		ask: func(ctx context.Context, _ *sql.DB) (bool, error) {
			mu.Lock()
			asked++
			f := answer
			mu.Unlock()
			return f(ctx)
		},
	}

	// An index that never answers: the question ends by itself.
	set(func(ctx context.Context) (bool, error) {
		dl, ok := ctx.Deadline()
		if !ok || time.Until(dl) > indexHoldsWait {
			t.Errorf("asked with no deadline within %s", indexHoldsWait)
		}
		return false, context.DeadlineExceeded
	})
	if _, err := a.holds(context.Background(), db); err == nil {
		t.Fatal("no error from an index that did not answer")
	}
	// The statements right after it do not ask.
	for range 3 {
		now = now.Add(time.Second)
		if _, err := a.holds(context.Background(), db); !errors.Is(err, errIndexNotAsked) {
			t.Fatalf("err = %v, want errIndexNotAsked", err)
		}
	}
	if count() != 1 {
		t.Fatalf("asked %d times, want 1", count())
	}
	// Another server's index is asked: the silence is per index.
	other := &sql.DB{}
	set(func(context.Context) (bool, error) { return true, nil })
	if held, err := a.holds(context.Background(), other); err != nil || !held {
		t.Fatalf("other index: %v, %v", held, err)
	}
	// Past the wait it is asked again, and an answer ends the silence.
	now = now.Add(indexHoldsBackoff)
	if held, err := a.holds(context.Background(), db); err != nil || !held {
		t.Fatalf("after the wait: %v, %v", held, err)
	}
	now = now.Add(time.Second)
	if _, err := a.holds(context.Background(), db); err != nil {
		t.Fatalf("after an answer: %v", err)
	}
	if count() != 4 {
		t.Fatalf("asked %d times, want 4", count())
	}

	// A statement that was itself cancelled is not an index that is silent.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	release := make(chan struct{})
	set(func(context.Context) (bool, error) { <-release; return false, nil })
	if _, err := a.holds(ctx, db); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the statement's own", err)
	}
	close(release)
	set(func(context.Context) (bool, error) { return false, nil })
	if _, err := a.holds(context.Background(), db); err != nil {
		t.Fatalf("asked after a cancelled statement: %v", err)
	}
}

// The statement does not wait for a question that outlives its time: giving
// up a read on a silent index takes 5 s more to try to stop it there.
func TestIndexHoldsAsker_doesNotWaitForTheQuestionToEnd_3888(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	a := &indexHoldsAsker{
		now:  time.Now,
		wait: 50 * time.Millisecond,
		ask: func(ctx context.Context, _ *sql.DB) (bool, error) {
			<-release // as querykill's guard does past the deadline
			return false, ctx.Err()
		},
	}
	db := &sql.DB{}
	start := time.Now()
	if _, err := a.holds(context.Background(), db); !errors.Is(err, errIndexSilent) {
		t.Fatalf("err = %v, want errIndexSilent", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("waited %s for a question it had given up", took)
	}
	if _, err := a.holds(context.Background(), db); !errors.Is(err, errIndexNotAsked) {
		t.Fatalf("err = %v, want errIndexNotAsked", err)
	}
}

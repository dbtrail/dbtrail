package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/parser"
)

// Edge cases for the shared look budget, written before the code:
//
//	two looks  : the first waits part of the ceiling, the second gets only
//	             the rest, and the error reports the whole wait
//	spent      : once the budget is gone a later look still reads once, fails
//	             at once on an earlier statement, and passes on none
//	off        : a zero ceiling never reads the process list
//	quick look : a look that finds nothing costs almost no budget

func budgetWith(ceiling time.Duration, probe cleanupProbe) *lookBudget {
	return &lookBudget{ceiling: ceiling, poll: 5 * time.Millisecond, probe: func(*sql.DB) cleanupProbe { return probe }}
}

// busyUntil answers with an earlier statement until t, then with none.
func busyUntil(t time.Time, looks *atomic.Int32) cleanupProbe {
	_, busy, idle := waitFixture()
	return func(ctx context.Context) ([]processRow, error) {
		looks.Add(1)
		if time.Now().Before(t) {
			return busy()
		}
		return idle()
	}
}

func TestLookBudget_twoLooksShareTheCeiling(t *testing.T) {
	const ceiling = 300 * time.Millisecond
	var looks atomic.Int32
	firstEnds := time.Now().Add(200 * time.Millisecond)
	probe := busyUntil(firstEnds, &looks)
	b := budgetWith(ceiling, func(ctx context.Context) ([]processRow, error) { return probe(ctx) })

	if stopped, err := b.await(context.Background(), nil, nil); stopped || err != nil {
		t.Fatalf("first look: stopped=%v err=%v", stopped, err)
	}
	// The second look meets a statement that never ends.
	_, busy, _ := waitFixture()
	b.probe = func(*sql.DB) cleanupProbe {
		return func(context.Context) ([]processRow, error) { return busy() }
	}
	start := time.Now()
	_, err := b.await(context.Background(), nil, nil)
	took := time.Since(start)
	var ec *EarlierCleanupError
	if !errors.As(err, &ec) {
		t.Fatalf("second look: %v, want the ceiling failure", err)
	}
	if took >= 200*time.Millisecond {
		t.Errorf("the second look waited %s; it had about 100ms of the %s ceiling left", took, ceiling)
	}
	if ec.Waited < ceiling || ec.Waited > ceiling+150*time.Millisecond {
		t.Errorf("reported wait %s, want the whole wait of the start, about %s", ec.Waited, ceiling)
	}
}

func TestLookBudget_spentBudgetStillLooksOnce(t *testing.T) {
	_, busy, idle := waitFixture()
	var looks atomic.Int32
	b := budgetWith(time.Millisecond, func(context.Context) ([]processRow, error) { looks.Add(1); return idle() })
	b.spent = time.Hour
	if _, err := b.await(context.Background(), nil, nil); err != nil || looks.Load() != 1 {
		t.Errorf("nothing running: err=%v looks=%d, want nil after one look", err, looks.Load())
	}
	b.probe = func(*sql.DB) cleanupProbe {
		return func(context.Context) ([]processRow, error) { looks.Add(1); return busy() }
	}
	start := time.Now()
	if _, err := b.await(context.Background(), nil, nil); !errors.Is(err, ErrEarlierCleanupRunning) {
		t.Errorf("an earlier statement with no budget left: %v", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Errorf("waited %s with no budget left", time.Since(start))
	}
}

func TestLookBudget_zeroCeilingNeverLooks(t *testing.T) {
	var looks atomic.Int32
	b := budgetWith(0, func(context.Context) ([]processRow, error) { looks.Add(1); return nil, nil })
	for range 2 {
		if stopped, err := b.await(context.Background(), nil, nil); stopped || err != nil {
			t.Fatalf("stopped=%v err=%v", stopped, err)
		}
	}
	if looks.Load() != 0 {
		t.Errorf("read the process list %d times with the look off", looks.Load())
	}
}

func TestNewLookBudgetTakesTheFlag(t *testing.T) {
	old := ResumeCleanupWait
	defer func() { ResumeCleanupWait = old }()
	ResumeCleanupWait = 7 * time.Minute
	if b := newLookBudget(); b.ceiling != 7*time.Minute || b.spent != 0 || b.probe == nil {
		t.Errorf("%+v", b)
	}
}

// One fires OnRunStart on every pass, its own restarts included.
func TestOneFiresOnRunStartPerPass(t *testing.T) {
	prevFn, prevDelay := oneRunFn, cutRestartDelay
	t.Cleanup(func() { oneRunFn, cutRestartDelay = prevFn, prevDelay })
	cutRestartDelay = time.Millisecond
	cut := &parser.ResentCutTransactionError{GTID: "0-1-7", Rows: 3}
	passes := 0
	oneRunFn = func(context.Context, Config) error {
		passes++
		if passes < 3 {
			return cut
		}
		return nil
	}
	var starts atomic.Int32
	if err := One(context.Background(), Config{Hooks: &Hooks{OnRunStart: func() { starts.Add(1) }}}); err != nil {
		t.Fatal(err)
	}
	if passes != 3 || starts.Load() != 3 {
		t.Errorf("passes %d, OnRunStart %d; want one per pass", passes, starts.Load())
	}
	// No hooks at all still works.
	passes = 0
	if err := One(context.Background(), Config{}); err != nil || passes != 3 {
		t.Fatalf("without hooks: err=%v passes=%d", err, passes)
	}
}

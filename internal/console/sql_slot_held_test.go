package console

import (
	"context"
	"errors"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// heldSlot runs a statement that keeps its slot for another run and whose
// client leaves before that run starts.
type heldSlot struct {
	t        *testing.T
	leave    context.CancelFunc
	released int
}

func (s *heldSlot) Reserve(context.Context, string) (sqlSlot, error) { return s, nil }

func (s *heldSlot) Run(ctx context.Context, job sqlsandbox.Job) (sqlsandbox.Result, error) {
	if !job.KeepSlot(&sqlPreviousCopy{}) {
		s.t.Error("the slot was not kept for the run on the snapshot before")
	}
	s.leave()
	return sqlsandbox.Result{}, ctx.Err()
}

func (s *heldSlot) Release() { s.released++ }

// A slot kept for a run that never starts is given back, once (#3378).
func TestSQLStatement_keptSlotIsReleasedWhenTheClientLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slot := &heldSlot{t: t, leave: cancel}
	f := newSQLFixture(t, slot, false)
	_, err := f.s.runSQLVouched(ctx, f.s.cm.boot, "u", "SELECT count(*) FROM shop.orders", "", 0, sqlsandbox.Session{}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the statement cancelled", err)
	}
	if slot.released != 1 {
		t.Fatalf("the kept slot was released %d times, want 1", slot.released)
	}
}

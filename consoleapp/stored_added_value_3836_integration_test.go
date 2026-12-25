//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A copy that an update before #3827 may have written a stored value into
// (#3836), end to end: the real mydumper, capture and fold. The update that
// folded the late-read change of an added TEXT column writes its files as a
// build before the check did. The next update goes through and names the
// table as one that may hold such a value, and reads nothing from the source.
// Only once the operator names the table is it refused, alone, as a change of
// its columns; the schedule's choice is then to read that table again; the
// update from that read goes through and the copy equals the source; and the
// update after it says nothing more about the table.
func TestIntegrationStoredAddedValueReadAgain_3836(t *testing.T) {
	r := newRereadRig(t)
	r.captured(t)
	if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
		t.Fatalf("stop the capture: %v", err)
	}
	testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN memo TEXT NULL")
	testutil.MustExec(t, r.src, "UPDATE orders SET memo = 'hello' WHERE id = 3")
	// Times in the index are whole seconds: the snapshot must fall in a
	// later second than the row change.
	time.Sleep(2 * time.Second)
	if err := r.capture.Start(r.ctx, r.ent); err != nil {
		t.Fatalf("start the capture again: %v", err)
	}
	r.captured(t)
	waitReadSaved3757(t, r)
	restore := reconstruct.WithoutAddedValuesStampForTest()
	st := r.refresh(r.req)
	restore()
	if st.State != "succeeded" {
		t.Fatalf("the update that folds the late change: %q (%s)", st.State, st.LastError)
	}

	testutil.MustExec(t, r.src, "UPDATE items SET val = 'later' WHERE id = 7")
	r.captured(t)
	for range 2 {
		st = r.refresh(r.req)
		if st.State != "succeeded" {
			t.Fatalf("the next update: %q (%s), want it to go through and warn", st.State, st.LastError)
		}
		if len(st.StoredValueTables) != 1 || st.StoredValueTables[0].Name != r.srcName+".orders" ||
			!strings.Contains(st.StoredValueTables[0].Reason, "`memo`") {
			t.Fatalf("tables that may hold a stored value = %+v, want orders alone, naming memo", st.StoredValueTables)
		}
		if len(st.RefusedTables) != 0 {
			t.Fatalf("refused tables = %+v, want none: nothing is read again unasked", st.RefusedTables)
		}
	}

	// As the option does at start: every update of this process carries it.
	r.sup.rereadStoredValues = []string{r.srcName + ".orders"}
	st = r.refresh(r.req)
	if st.State != "failed" {
		t.Fatalf("the update with orders named: %q, want it refused for orders", st.State)
	}
	if len(st.RefusedTables) != 1 || st.RefusedTables[0].Name != r.srcName+".orders" ||
		st.RefusedTables[0].Verdict != reconstruct.RefreshVerdictRefusedDDL {
		t.Fatalf("refused tables = %+v, want orders alone as %s (%s)", st.RefusedTables, reconstruct.RefreshVerdictRefusedDDL, st.LastError)
	}
	if !strings.Contains(st.LastError, "`memo`") {
		t.Errorf("the refusal does not name the column: %s", st.LastError)
	}
	tables, whyNot := rereadChoice(st, map[string]bool{})
	if len(tables) != 1 || tables[0] != r.srcName+".orders" {
		t.Fatalf("the schedule's choice = %v (%s), want a read of orders alone", tables, whyNot)
	}

	if st := r.refresh(r.rereadReq("orders")); st.State != "succeeded" {
		t.Fatalf("the update from a read of orders: %q (%s)", st.State, st.LastError)
	}
	r.wantSource(t)
	r.wantWorkEmpty(t)

	testutil.MustExec(t, r.src, "UPDATE orders SET memo = 'again' WHERE id = 4")
	r.captured(t)
	st = r.refresh(r.req)
	if st.State != "succeeded" {
		t.Fatalf("the update after the read: %q (%s)", st.State, st.LastError)
	}
	if len(st.StoredValueTables) != 0 {
		t.Fatalf("after the read, tables that may hold a stored value = %+v, want none", st.StoredValueTables)
	}
	r.wantSource(t)
}

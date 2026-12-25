//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... ADD COLUMN with no write on the source after it
// (#3749): the tick a minute later starts the update all the same, once
// capture has saved its position past the statement, and the update fills
// the column in with no full read. Before, the look waited for a write, and
// at the slot the table was read again from the source.
func TestIntegrationScheduleEarly_noRowChangeAfterTheStatement_3749(t *testing.T) {
	r := newRereadRig(t)
	h, err := console.OpenBaselineHistory(t.TempDir() + "/h.json")
	if err != nil {
		t.Fatal(err)
	}
	r.sup.history = h
	firstRead := r.sup.Status(r.req.ServerID).Since
	e, ok := r.reg.Get(r.req.ServerID)
	if !ok {
		t.Fatal("the rig's server is not in its registry")
	}
	e.BackupSchedule = &console.BackupSchedule{Every: "1h", At: "00:00"}
	if err := r.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	forgetMySQLShape(t)
	b := newBackupScheduler(r.sup, r.reg, true, true)
	b.window = nil
	t0 := time.Now().UTC().Truncate(time.Hour)
	b.tick(context.Background(), t0.Add(5*time.Second)) // observes the slot, and the first look records

	testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
	r.captured(t)
	// The statement is the last thing the source writes.
	testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN flag2 INT NOT NULL DEFAULT 3")
	waitRecorded3749(t, r, "flag2")
	r.savedPast(t)

	jobs := len(h.List(e.ID))
	st := scheduleSlot(t, b, e.ID, t0.Add(65*time.Second))
	if got := len(h.List(e.ID)); got != jobs+1 || st.LastFallbackAt != "" {
		t.Fatalf("%d job(s) ran and the fallback is %q; want the one update and no fallback", got-jobs, st.LastFallbackAt)
	}
	if st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" || !st.Last.Published {
		t.Fatalf("the tick after the ADD COLUMN ended with %+v; want an update, published", st)
	}
	if got := r.sup.Status(e.ID).Since; got != firstRead {
		t.Fatalf("a full read ran (the dump slot moved from %s to %s)", firstRead, got)
	}
	if def := footer3757(t, r, "orders"); !strings.Contains(def, "`flag2` int NOT NULL DEFAULT '3'") {
		t.Fatalf("the copy's definition of orders does not have flag2:\n%s", def)
	}
	wantSource3749(t, r)

	// Writes after it reach the copy by the next update, as usual.
	testutil.MustExec(t, r.src, "UPDATE orders SET flag2 = 9, val = 'after' WHERE id = 6")
	r.captured(t)
	r.savedPast(t)
	if st := r.refresh(r.req); st.State != "succeeded" {
		t.Fatalf("the update after: %q (%s)", st.State, st.LastError)
	}
	wantSource3749(t, r)
}

// waitRecorded3749 waits for capture to record a statement whose text holds
// needle. With no write after the statement there is no row change to wait
// for (rereadRig.captured), and savedPast reads the newest statement
// recorded, which must be this one.
func waitRecorded3749(t *testing.T, r *rereadRig, needle string) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var n int
		_ = r.index.QueryRow("SELECT COUNT(*) FROM schema_changes WHERE INSTR(ddl_query, ?) > 0", needle).Scan(&n)
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("capture did not record the statement with %q", needle)
		}
	}
}

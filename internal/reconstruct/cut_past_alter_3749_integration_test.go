//go:build integration

package reconstruct_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE with no row change indexed after it, of any table (#3749):
// the newest indexed row change ends before the statement, so the update's
// cut used to be before it, the statement was refused as one capture had not
// passed, and the table was read again from the source. With capture's
// position saved past the statement the update now reaches it, and applies
// it as it does a statement followed by a row change. The update after
// that one, with row changes after the statement, goes on from there.
func TestFold_columnAlterWithNoRowChangeAfter_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name  string
		rig   func(t *testing.T) *fold3520
		seed  func(t *testing.T, f *fold3520)
		more  []string // the columns shown between id and status
		want  []string
		later string // a row change after the statement, for the second update
		then  []string
	}{
		{"added", newFold3520, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, addFlag3520, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
		}, []string{"flag"}, []string{"1=5/a", "2=5/b-before", "3=5/c", "4=5/d"},
			`{"id":3,"flag":9,"status":"c-after"}`, []string{"1=5/a", "2=5/b-before", "3=9/c-after", "4=5/d"}},
		{"dropped", func(t *testing.T) *fold3520 { return newFold3749(t, orders3749Create) }, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, dropFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, false)
		}, nil, []string{"1=a", "2=b-before", "3=c", "4=d"},
			`{"id":3,"status":"c-after"}`, []string{"1=a", "2=b-before", "3=c-after", "4=d"}},
		{"renamed", func(t *testing.T) *fold3520 { return newFold3749(t, orders3749Create) }, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, renameFlag3749, 2)
			snapshotRenamed3749(t, f, 2, 10*time.Minute)
		}, []string{"state"}, []string{"1=10/a", "2=21/b-before", "3=30/c", "4=40/d"},
			`{"id":3,"state":31,"status":"c-after"}`, []string{"1=10/a", "2=21/b-before", "3=31/c-after", "4=40/d"}},
		{"widened", func(t *testing.T) *fold3520 { return newFold3749(t, orders3749Create) }, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, widenFlag3749, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
		}, []string{"flag"}, []string{"1=10/a", "2=21/b-before", "3=30/c", "4=40/d"},
			`{"id":3,"flag":5000000000,"status":"c-after"}`, []string{"1=10/a", "2=21/b-before", "3=5000000000/c-after", "4=40/d"}},
	} {
		for i, deltas := range []bool{false, true, true} {
			gtid := i == 2
			t.Run(fmt.Sprintf("%s/deltas_%v/gtid_%v", tc.name, deltas, gtid), func(t *testing.T) {
				f := tc.rig(t)
				tc.seed(t, f)
				// Saved past the statement, and inside a later transaction
				// when capture is by GTID: the update ends at the
				// statement's end (900), not there.
				f.captureState(t, "mysql", 1000, "{}")
				if gtid {
					testutil.MustExec(t, f.db, `UPDATE stream_state SET mode = 'gtid' WHERE id = 1`)
				}
				_, failures, err := f.run(t, 30*time.Minute, deltas)
				if err != nil || len(failures) > 0 {
					t.Fatalf("the update with no row change after the statement: err=%v failures=%+v", err, failures)
				}
				if got, _, _ := stateOf3749(t, f, 30*time.Minute, tc.more...); !equalStrings(got, tc.want) {
					t.Errorf("state = %v, want %v", got, tc.want)
				}
				// The copy is stamped at the statement's end: the next
				// update starts after it, with a row change that capture
				// had read before but not yet ended (950, by GTID).
				if pos := anchorPos3749(t, f, 30*time.Minute); pos != "900" {
					t.Errorf("the copy is stamped at position %s, want the statement's end, 900", pos)
				}
				f.event(t, 40*time.Minute, 950, 2, "3", tc.later)
				f.captureState(t, "mysql", 2000, "{}")
				reps, failures, err := f.run(t, 50*time.Minute, deltas)
				if err != nil || len(failures) > 0 {
					t.Fatalf("the update after: err=%v failures=%+v", err, failures)
				}
				if deltas && (len(reps) != 1 || !reps[0].TableDelta || reps[0].DeltaCompacted != "") {
					t.Errorf("the update after must extend the chain, not rewrite: %+v", reps)
				}
				if got, _, _ := stateOf3749(t, f, 50*time.Minute, tc.more...); !equalStrings(got, tc.then) {
					t.Errorf("after the next update: state = %v, want %v", got, tc.then)
				}
			})
		}
	}
}

// What keeps the cut where it was, and the refusal with it: a position
// saved before the statement, a statement that ran after the run's target,
// and a statement the update does not apply.
func TestFold_columnAlterPastTheCutStillRefused_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name string
		stmt string
		with func(t *testing.T, f *fold3520)
		want string
	}{
		{"capture's position is before the statement", widenFlag3749, func(t *testing.T, f *fold3520) {
			f.captureState(t, "mysql", 600, "{}")
		}, "capture has not passed"},
		// The run's target is before the statement ran: the statement is
		// not this run's, and the table is refused as it was before, by
		// the schema snapshot the statement left.
		{"the statement ran after the run's target", widenFlag3749, func(t *testing.T, f *fold3520) {
			testutil.MustExec(t, f.db, `UPDATE schema_changes SET detected_at = ?`, f.stamp(45*time.Minute))
		}, "type changed since: flag (int -> bigint)"},
		{"a statement the update does not apply", "ALTER TABLE orders CHANGE COLUMN flag flag2 BIGINT NOT NULL", func(t *testing.T, f *fold3520) {}, "type changed since: flag (int -> bigint)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, tc.stmt, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
			f.captureState(t, "mysql", 1000, "{}")
			tc.with(t, f)
			_, failures, err := f.run(t, 30*time.Minute, true)
			msg := fmt.Sprint(err)
			if err == nil && len(failures) == 1 {
				msg, err = failures[0].Err.Error(), failures[0].Err
			}
			if !errors.Is(err, reconstruct.ErrSchemaChanged) || !strings.Contains(msg, tc.want) {
				t.Fatalf("want a refusal saying %q, got: %s", tc.want, msg)
			}
		})
	}
}

// anchorPos3749 is the binlog position the newest copy of shop.orders is
// stamped with.
func anchorPos3749(t *testing.T, f *fold3520, at time.Duration) string {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(context.Background(), f.root, "shop", "orders", f.h0.Add(at))
	if err != nil {
		t.Fatalf("FindBaseline: %v", err)
	}
	md, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatalf("read footer: %v", err)
	}
	return fmt.Sprint(md.BinlogPos)
}

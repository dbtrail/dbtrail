//go:build integration

package reconstruct_test

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3497: with Percona XtraDB Cluster behind a proxy, capture's connection can
// move to another node and back between two updates. Each node numbers its
// own binlog files, so positions of the two do not compare. An update read
// by position then cut off the other node's changes (1,500 of 1,848 rows on a
// real cluster, published as "ended well"), and kept the wrong change of a
// row both nodes touched. Read by id, the order capture wrote them in, the
// window holds every change and the later change is the later one.

// cutIDOf reads MetaKeyCutEventID off the file the next update resumes from.
func cutIDOf(t *testing.T, base string, deltas bool) uint64 {
	t.Helper()
	path := base
	if deltas {
		chain, err := baseline.ListTableDelta(t.Context(), base)
		if err != nil {
			t.Fatal(err)
		}
		if chain != nil {
			path = chain.Last().Upserts
		}
	}
	m, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatalf("footer of %s: %v", path, err)
	}
	return m.CutEventID
}

var idWindowVariants = []struct {
	name          string
	deltas, carry bool
}{
	{"table rewritten", false, false},
	{"table carried forward when unchanged", false, true},
	{"delta pairs", true, false},
	{"delta pairs, carried forward when unchanged", true, true},
}

func TestRefresh_writerMovesBetweenNodesNumberedApart_3497(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			// The first update folded event 10 (binlog.000007:100-200).
			r, T := renumberRig(t, tc.deltas, tc.carry)
			p, _, _, err := reconstruct.FindBaseline(r.ctx, r.root, r.schema, "orders", T)
			if err != nil {
				t.Fatal(err)
			}
			if got := cutIDOf(t, p, tc.deltas); got != 10 {
				t.Fatalf("first update's cut by id = %d, want 10", got)
			}

			// The issue's shape: the writer moves to node 3, whose files are
			// numbered higher, and comes back to node 1 before the update. The
			// newest change is node 1's, so a cut by position drops node 3's.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"D"}`)
			// A change capture indexed late: it ran hours before the snapshot, on the
			// node numbered lower, so its hour's newest position sorts before the
			// anchor; its id is after it, and the read must reach back to it.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 25, 100, T.Add(-3*time.Hour), "1", `{"id":1,"status":"L"}`)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 30, 1000, T.Add(20*time.Minute), "3", `{"id":3,"status":"E"}`)
			base, rep := r.refresh(t, T.Add(time.Hour), tc.deltas, tc.carry)
			if got, want := lagState(t, base, tc.deltas), []string{"1=L", "2=D", "3=E"}; !equalStrings(got, want) {
				t.Fatalf("after node 3 and back: published %v, want %v", got, want)
			}
			if rep.EventsApplied != 3 {
				t.Fatalf("applied %d events, want 3", rep.EventsApplied)
			}
			if got := cutIDOf(t, base, tc.deltas); got != 30 {
				t.Fatalf("cut by id = %d, want 30", got)
			}

			// A row both nodes changed (the 1674/1848 case): node 3 first, node 1
			// after, and node 3 again last, so the window holds both changes.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 40, 300, T.Add(70*time.Minute), "1", `{"id":1,"status":"1674"}`)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 50, 1200, T.Add(80*time.Minute), "1", `{"id":1,"status":"1848"}`)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 60, 500, T.Add(90*time.Minute), "2", `{"id":2,"status":"F"}`)
			base, _ = r.refresh(t, T.Add(2*time.Hour), tc.deltas, tc.carry)
			if got, want := lagState(t, base, tc.deltas), []string{"1=1848", "2=F", "3=E"}; !equalStrings(got, want) {
				t.Fatalf("a row both nodes changed: published %v, want %v", got, want)
			}

			// A node whose files are numbered LOWER than the anchor's.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000001", 70, 100, T.Add(130*time.Minute), "3", `{"id":3,"status":"H"}`)
			base, _ = r.refresh(t, T.Add(3*time.Hour), tc.deltas, tc.carry)
			if got, want := lagState(t, base, tc.deltas), []string{"1=1848", "2=F", "3=H"}; !equalStrings(got, want) {
				t.Fatalf("a node numbered lower: published %v, want %v", got, want)
			}
		})
	}
}

// A capture restart deletes what it indexed after its saved position and
// indexes it again with new, higher ids (deleteEventsSinceCheckpoint). The
// update after it lays those changes over the snapshot again: the same row
// images in the same order, so the copy is the same, and the arithmetic,
// which would count them twice, is not checked for that window.
func TestRefresh_aReplayAfterARestartIsAppliedAgainHarmlessly_3497(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			r, T := renumberRig(t, tc.deltas, tc.carry)
			testutil.MustExec(t, r.db, `DELETE FROM binlog_events WHERE event_id = 10`)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 11, 100, T.Add(-time.Hour), "1", `{"id":1,"status":"A"}`)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 12, 300, T.Add(10*time.Minute), "2", `{"id":2,"status":"D"}`)
			base, rep := r.refresh(t, T.Add(time.Hour), tc.deltas, tc.carry)
			if got, want := lagState(t, base, tc.deltas), []string{"1=A", "2=D", "3=shipped"}; !equalStrings(got, want) {
				t.Fatalf("after a replay: published %v, want %v", got, want)
			}
			if len(rep.ArithmeticProblems) != 0 {
				t.Fatalf("a replayed window reported arithmetic problems: %v", rep.ArithmeticProblems)
			}
			if tc.deltas && rep.ArithmeticChecked {
				t.Fatal("a replayed window's arithmetic was checked: it counts the replayed change twice")
			}
		})
	}
}

// A snapshot written by an older build carries no cut by id: its update reads
// by position, as before (here the event from a node numbered lower refuses,
// as it did), and an ordinary update from it stamps the key, so the update
// after that reads by id.
func TestRefresh_aSnapshotWithoutTheCutByIDReadsByPosition_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	mark := reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200}.Encode()
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900, mark, [][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 20, 100, T.Add(40*time.Minute), "2", `{"id":2,"status":"D"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("old snapshot, change from a node numbered lower: err = %v, want ErrBinlogRenumbered (the rule by position)", err)
	}

	r2, T2 := renumberRig(t, false, false)
	seedFullRead(t, r2, T2.Add(30*time.Minute), "binlog.000007", 900, mark, [][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r2.db, r2.schema, "orders", "binlog.000007", 20, 1000, T2.Add(40*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _ := r2.refresh(t, T2.Add(time.Hour), false, false)
	if got := cutIDOf(t, base, false); got != 20 {
		t.Fatalf("an update from an old snapshot stamped cut by id %d, want 20", got)
	}
	insertEventAt(t, r2.db, r2.schema, "orders", "binlog.000005", 30, 100, T2.Add(70*time.Minute), "2", `{"id":2,"status":"D"}`)
	base, _ = r2.refresh(t, T2.Add(2*time.Hour), false, false)
	if got, want := lagState(t, base, false), []string{"1=A", "2=D", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("the update after: published %v, want %v", got, want)
	}
}

// An index `bintrail index` also wrote: ids are not the order of capture, so
// nothing is read by id and no cut by id is stamped.
func TestRefresh_aBackfilledIndexStampsNoCutByID_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	testutil.MustExec(t, r.db, `INSERT INTO index_state (binlog_file, file_size, last_position, events_indexed, status, started_at, completed_at)
		VALUES ('binlog.000005', 1, 150, 1, 'completed', ?, ?)`, T.Add(10*time.Minute).Format("2006-01-02 15:04:05"), T.Add(11*time.Minute).Format("2006-01-02 15:04:05"))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 20, 1000, T.Add(20*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _ := r.refresh(t, T.Add(time.Hour), false, false)
	if got := cutIDOf(t, base, false); got != 0 {
		t.Fatalf("a backfilled index stamped cut by id %d, want none", got)
	}
	if got, want := lagState(t, base, false), []string{"1=A", "2=paid", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
}

// seedDump is seedFullRead as the daemon's full read writes it today: marked
// as a dump, with the DDL mark beside the event mark.
func seedDump(t *testing.T, r *floorRig, at time.Time, file string, pos uint64, mark, ddlMark string, rows [][]string) {
	t.Helper()
	snapDir := filepath.Join(r.root, strings.ReplaceAll(at.UTC().Format(time.RFC3339), ":", "-"))
	cols, err := baseline.ParseSchemaText(ordersCreateSQL)
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeyCreateTableSQL:   ordersCreateSQL,
		baseline.MetaKeyBinlogFile:       file,
		baseline.MetaKeyBinlogPos:        strconv.FormatUint(pos, 10),
		baseline.MetaKeyEventMark:        mark,
		baseline.MetaKeySnapshotProducer: baseline.ProducerDump,
		"bintrail.snapshot_timestamp":    at.UTC().Format(time.RFC3339),
	}
	if ddlMark != "" {
		md[baseline.MetaKeyDDLMark] = ddlMark
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, r.schema, "orders.parquet"), cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := w.WriteRow(row, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(snapDir); err != nil {
		t.Fatal(err)
	}
}

// The first update after a full read. The read's position is wherever the
// proxy sent it; its event mark, read before mydumper started, is an id. The
// update reads every id after the mark once capture has passed the read (an
// event stamped more than the margin after it, event 20 here): the changes the
// read lacks, and some it already holds (event 15 here), laid over it again
// with no effect.
func TestRefresh_theFirstUpdateAfterAFullReadReadsFromItsEventMark_3497(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		t.Run("deltas="+strconv.FormatBool(deltas), func(t *testing.T) {
			r, T := renumberRig(t, deltas, false)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 15, 500, T.Add(20*time.Minute), "1", `{"id":1,"status":"A"}`)
			seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
				reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200}.Encode(), "",
				[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
			// After the read, a node whose files are numbered lower; stamped past
			// the read plus the margin, so capture has passed the read.
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 20, 100, T.Add(45*time.Minute), "2", `{"id":2,"status":"D"}`)
			base, rep, err := r.refreshErr(T.Add(time.Hour), deltas, false)
			if err != nil {
				t.Fatalf("the update after a full read: %v", err)
			}
			if got, want := lagState(t, base, deltas), []string{"1=A", "2=D", "3=shipped"}; !equalStrings(got, want) {
				t.Fatalf("published %v, want %v", got, want)
			}
			if len(rep.ArithmeticProblems) != 0 {
				t.Fatalf("arithmetic problems: %v", rep.ArithmeticProblems)
			}
		})
	}
}

// A schema change recorded near the full read can sit between its event mark
// and the read itself, where laying older changes over the read would undo
// it (a TRUNCATE above all). Such an update reads by position, as before: the
// change from a node numbered lower then refuses, as it did.
func TestRefresh_aSchemaChangeNearTheFullReadKeepsTheRuleByPosition_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000007', 450, 'shop', 'items', 'ALTER TABLE', 'ALTER TABLE items ADD COLUMN c INT')`,
		T.Add(25*time.Minute).Format("2006-01-02 15:04:05"))
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200}.Encode(), "",
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 20, 100, T.Add(45*time.Minute), "2", `{"id":2,"status":"D"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("a schema change near the full read: err = %v, want the rule by position (ErrBinlogRenumbered)", err)
	}
}

// A change indexed before the update ran but stamped after the time it
// targets is not in this update (its time filter leaves it out), so the cut
// by id must end before it: the next update starts after the cut and would
// otherwise never read it.
func TestRefresh_aChangePastTheTargetIsLeftToTheNextUpdate_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 20, 100, T.Add(10*time.Minute), "2", `{"id":2,"status":"D"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 30, 1000, T.Add(90*time.Minute), "3", `{"id":3,"status":"E"}`)
	// Indexed after that change, with a time inside the window (a statement
	// that started early and committed late): after the cut by id, so it is
	// the next update's, as it is by position.
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 35, 1200, T.Add(30*time.Minute), "1", `{"id":1,"status":"M"}`)
	base, _ := r.refresh(t, T.Add(time.Hour), false, false)
	if got, want := lagState(t, base, false), []string{"1=A", "2=D", "3=shipped"}; !equalStrings(got, want) {
		t.Fatalf("update at T+1h: published %v, want %v", got, want)
	}
	if got := cutIDOf(t, base, false); got != 29 {
		t.Fatalf("cut by id = %d, want 29: the id before the first change past the target", got)
	}
	base, _ = r.refresh(t, T.Add(2*time.Hour), false, false)
	if got, want := lagState(t, base, false), []string{"1=M", "2=D", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("the next update: published %v, want %v", got, want)
	}
}

// A chain of table deltas over a full read (what the schedule writes): the
// anchor is the newest pair, which a refresh wrote and which carries its cut
// by id, while the base the chain stands on is a dump. Every update of the
// chain reads by id, not only the first after the full read.
func TestRefresh_deltaPairsOverAFullReadKeepReadingByID_3497(t *testing.T) {
	r, T := renumberRig(t, true, false)
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200}.Encode(), "",
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 20, 1000, T.Add(45*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _ := r.refresh(t, T.Add(time.Hour), true, false)
	if got := cutIDOf(t, base, true); got != 20 {
		t.Fatalf("the first pair's cut by id = %d, want 20", got)
	}
	// The writer moves to a node numbered higher and back: by position the
	// cut on node 1 drops node 3's change.
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 100, T.Add(70*time.Minute), "2", `{"id":2,"status":"D"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1200, T.Add(80*time.Minute), "1", `{"id":1,"status":"G"}`)
	base, _ = r.refresh(t, T.Add(2*time.Hour), true, false)
	if got, want := lagState(t, base, true), []string{"1=G", "2=D", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("the second pair over a full read: published %v, want %v", got, want)
	}
}

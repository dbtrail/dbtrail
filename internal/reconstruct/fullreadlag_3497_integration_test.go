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

// #3497: the first update after a full read reads the ids after the read's
// event mark, taken BEFORE mydumper started. While capture is still behind the
// read, those ids end before it, and laying them over the read puts back rows
// older than the read: a row returns to an earlier value, a deleted row comes
// back. Until an event in the window shows capture passed the read, the table
// is carried forward as the read left it.
//
// The source in these tests, one server:
//
//	pos 500 (T+20m): UPDATE id=2 -> "old"   indexed after the mark (id 15)
//	pos 600 (T+22m): UPDATE id=3 -> "x"     indexed after the mark (id 16)
//	pos 700 (T+25m): UPDATE id=2 -> "new"   indexed late (id 17)
//	pos 800 (T+26m): DELETE id=3            indexed late (id 18)
//	pos 900 (T+30m): the full read: 1=A, 2=new, no row 3

var lagMark = reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200}.Encode()

func seedLaggingFullRead(t *testing.T, r *floorRig, T time.Time) {
	t.Helper()
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 15, 500, T.Add(20*time.Minute), "2", `{"id":2,"status":"old"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 16, 600, T.Add(22*time.Minute), "3", `{"id":3,"status":"x"}`)
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900, lagMark, "", [][]string{{"1", "A"}, {"2", "new"}})
}

// resumeFooterOf is the footer of the file the next update resumes from: the
// newest pair of a chain, or the table file when there is no chain (a table
// carried forward as the full read left it has none).
func resumeFooterOf(t *testing.T, base string, deltas bool) baseline.DumpMetadata {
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
	return m
}

// assertStillTheFullRead checks the next update will resume from the read
// itself: its position, its event mark, no cut by id.
func assertStillTheFullRead(t *testing.T, base string, deltas bool) {
	t.Helper()
	m := resumeFooterOf(t, base, deltas)
	if m.CutEventID != 0 || m.EventMark != lagMark || m.BinlogFile != "binlog.000007" || m.BinlogPos != 900 {
		t.Fatalf("the next update resumes from cut id %d, mark %q, %s:%d; want the full read's own place (no cut id, mark %q, binlog.000007:900)",
			m.CutEventID, m.EventMark, m.BinlogFile, m.BinlogPos, lagMark)
	}
}

func TestRefresh_captureBehindTheFullReadCarriesTheReadForward_3497(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			r, T := renumberRig(t, tc.deltas, tc.carry)
			seedLaggingFullRead(t, r, T)
			base, rep, err := r.refreshErr(T.Add(time.Hour), tc.deltas, tc.carry)
			if err != nil {
				t.Fatalf("first update after the full read: %v", err)
			}
			if got, want := readState(t, base, tc.deltas), []string{"1=A", "2=new"}; !equalStrings(got, want) {
				t.Fatalf("published %v, want the full read %v", got, want)
			}
			if !rep.CarriedForward {
				t.Fatal("the table was not carried forward as the read left it")
			}
			assertStillTheFullRead(t, base, tc.deltas)
		})
	}
}

// Capture then indexes what the read already held, from a node whose files
// are numbered lower than the read's (so positions say nothing), and an event
// stamped exactly the margin after the read: not past it, so still carried
// forward. One past it: the update reads by id from the read's event mark,
// and every change up to the read is in the window, so nothing older is left
// on top.
func TestRefresh_captureCatchesUpWithTheFullRead_3497(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			r, T := renumberRig(t, tc.deltas, tc.carry)
			seedLaggingFullRead(t, r, T)
			if _, _, err := r.refreshErr(T.Add(time.Hour), tc.deltas, tc.carry); err != nil {
				t.Fatalf("first update: %v", err)
			}
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 17, 700, T.Add(25*time.Minute), "2", `{"id":2,"status":"new"}`)
			testutil.MustExec(t, r.db, `INSERT INTO binlog_events
				(event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_before, row_after)
				VALUES (18, 'binlog.000005', 800, 850, ?, ?, 'orders', 3, '3', ?, NULL)`,
				T.Add(26*time.Minute).Format("2006-01-02 15:04:05"), r.schema, []byte(`{"id":3,"status":"x"}`))
			insertEventAt(t, r.db, r.schema, "items", "binlog.000005", 19, 950, T.Add(40*time.Minute), "9", `{"id":9,"status":"y"}`)
			base, _, err := r.refreshErr(T.Add(2*time.Hour), tc.deltas, tc.carry)
			if err != nil {
				t.Fatalf("second update: %v", err)
			}
			if got, want := readState(t, base, tc.deltas), []string{"1=A", "2=new"}; !equalStrings(got, want) {
				t.Fatalf("second update published %v, want %v", got, want)
			}
			assertStillTheFullRead(t, base, tc.deltas)

			insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 20, 1000, T.Add(41*time.Minute), "1", `{"id":1,"status":"B"}`)
			base, rep, err := r.refreshErr(T.Add(3*time.Hour), tc.deltas, tc.carry)
			if err != nil {
				t.Fatalf("third update: %v", err)
			}
			if got, want := readState(t, base, tc.deltas), []string{"1=B", "2=new"}; !equalStrings(got, want) {
				t.Fatalf("third update published %v, want %v", got, want)
			}
			if got := resumeFooterOf(t, base, tc.deltas).CutEventID; got != 20 {
				t.Fatalf("third update stamped cut by id %d, want 20 (read by id)", got)
			}
			if len(rep.ArithmeticProblems) != 0 {
				t.Fatalf("arithmetic problems: %v", rep.ArithmeticProblems)
			}
		})
	}
}

// One server: capture indexes the rest of the changes the read holds and one
// after it, in the read's own binlog numbering, right after the read. The
// newest event of the window is past the read's place and stamped after the
// read started, so the update after the read is not held for the margin: it
// reads by id and ends equal to the source.
func TestRefresh_captureOnTheReadsServerPassesItAtOnce_3497(t *testing.T) {
	for _, tc := range idWindowVariants {
		t.Run(tc.name, func(t *testing.T) {
			r, T := renumberRig(t, tc.deltas, tc.carry)
			seedLaggingFullRead(t, r, T)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 17, 700, T.Add(25*time.Minute), "2", `{"id":2,"status":"new"}`)
			testutil.MustExec(t, r.db, `INSERT INTO binlog_events
				(event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_before, row_after)
				VALUES (18, 'binlog.000007', 800, 850, ?, ?, 'orders', 3, '3', ?, NULL)`,
				T.Add(26*time.Minute).Format("2006-01-02 15:04:05"), r.schema, []byte(`{"id":3,"status":"x"}`))
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 19, 950, T.Add(31*time.Minute), "1", `{"id":1,"status":"B"}`)
			base, _, err := r.refreshErr(T.Add(time.Hour), tc.deltas, tc.carry)
			if err != nil {
				t.Fatalf("update: %v", err)
			}
			if got, want := readState(t, base, tc.deltas), []string{"1=B", "2=new"}; !equalStrings(got, want) {
				t.Fatalf("published %v, want %v", got, want)
			}
			if got := resumeFooterOf(t, base, tc.deltas).CutEventID; got != 19 {
				t.Fatalf("stamped cut by id %d, want 19 (read by id)", got)
			}
		})
	}
}

// A node whose files are numbered higher than the read's, and capture behind
// the read: its newest event sorts after the read's place, but was stamped
// before the read started. That is not past the read: the table is carried
// forward as the read left it.
func TestRefresh_aNodeNumberedHigherBehindTheReadDoesNotPassIt_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 15, 500, T.Add(20*time.Minute), "2", `{"id":2,"status":"old"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 16, 600, T.Add(22*time.Minute), "3", `{"id":3,"status":"x"}`)
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900, lagMark, "", [][]string{{"1", "A"}, {"2", "new"}})
	base, rep, err := r.refreshErr(T.Add(time.Hour), false, false)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if got, want := readState(t, base, false), []string{"1=A", "2=new"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want the full read %v", got, want)
	}
	if !rep.CarriedForward {
		t.Fatal("the table was not carried forward as the read left it")
	}
}

// A TRUNCATE between the event mark and the read, not indexed yet at the
// first update: nothing shows it, so only waiting keeps the truncated rows
// out. Once it is indexed and capture has passed the read, the schema change
// near the read sends the update to the rule by position.
func TestRefresh_truncateNotYetIndexed_3497(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		t.Run("deltas_"+strconv.FormatBool(deltas), func(t *testing.T) {
			r, T := renumberRig(t, deltas, false)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 15, 500, T.Add(20*time.Minute), "2", `{"id":2,"status":"old"}`)
			seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900, lagMark, "", [][]string{{"7", "after-truncate"}})
			base, _, err := r.refreshErr(T.Add(time.Hour), deltas, false)
			if err != nil {
				t.Fatalf("first update: %v", err)
			}
			if got, want := readState(t, base, deltas), []string{"7=after-truncate"}; !equalStrings(got, want) {
				t.Fatalf("first update published %v, want %v", got, want)
			}
			testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
				VALUES (?, 'binlog.000007', 720, ?, 'orders', 'TRUNCATE TABLE', 'TRUNCATE TABLE orders')`,
				T.Add(25*time.Minute).Format("2006-01-02 15:04:05"), r.schema)
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 20, 1000, T.Add(70*time.Minute), "7", `{"id":7,"status":"later"}`)
			base, _, err = r.refreshErr(T.Add(2*time.Hour), deltas, false)
			if err != nil {
				t.Fatalf("second update: %v", err)
			}
			if got, want := readState(t, base, deltas), []string{"7=later"}; !equalStrings(got, want) {
				t.Fatalf("second update published %v, want %v", got, want)
			}
		})
	}
}

// A TRUNCATE after the full read, recorded while capture is still behind the
// read: the update refuses, as any update with a destructive change in its
// window does, and is not carried forward as the read left it. Waiting comes
// after every refusal (the refusal is what asks for the table to be read
// again).
func TestRefresh_aTruncateAfterTheReadStillRefusesWhileCaptureIsBehind_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 15, 500, T.Add(20*time.Minute), "2", `{"id":2,"status":"old"}`)
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900, lagMark, "", [][]string{{"1", "A"}, {"2", "new"}})
	testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000007', 950, ?, 'orders', 'TRUNCATE TABLE', 'TRUNCATE TABLE orders')`,
		T.Add(35*time.Minute).Format("2006-01-02 15:04:05"), r.schema)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrDestructiveDDL) {
		t.Fatalf("update: err = %v, want ErrDestructiveDDL", err)
	}
}

// The source's clock runs 15 minutes ahead of the host that took the read: a
// TRUNCATE before the read is stamped after the read plus the margin, out of
// ddlNearFullRead's reach, and an event before the read looks past it. What
// stops the truncated row 2 from coming back is CheckDestructiveDDL, which
// places the TRUNCATE by the same time after the snapshot: the update is
// refused (a full read is asked for), and nothing is published.
func TestRefresh_aTruncateWithTheSourceClockAheadIsRefused_3497(t *testing.T) {
	r, T := renumberRig(t, false, false)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 15, 500, T.Add(35*time.Minute), "2", `{"id":2,"status":"old"}`)
	testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000007', 720, ?, 'orders', 'TRUNCATE TABLE', 'TRUNCATE TABLE orders')`,
		T.Add(45*time.Minute).Format("2006-01-02 15:04:05"), r.schema)
	seedDump(t, r, T.Add(30*time.Minute), "binlog.000007", 900, lagMark, "", [][]string{{"7", "after-truncate"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 20, 1000, T.Add(50*time.Minute), "7", `{"id":7,"status":"later"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrDestructiveDDL) {
		t.Fatalf("update: err = %v, want ErrDestructiveDDL", err)
	}
}

// A file with a cut by id and no event mark, over an index that was dropped
// and created again and has grown past that id: nothing tells the two indexes
// apart, so the window is read by position, which holds every new change. By
// id it would start after id 2 and leave the first two out.
func TestRefresh_aCutByIDWithoutAnEventMarkReadsByPosition_3497(t *testing.T) {
	var T time.Time
	r, _ := newLagRig(t, func(first time.Time) time.Time {
		T = first.Add(6*time.Hour + 30*time.Minute)
		return T.Add(-4 * time.Hour)
	})
	markStreamCaptured(t, r.db)
	at := T.Add(30 * time.Minute)
	snapDir := filepath.Join(r.root, strings.ReplaceAll(at.UTC().Format(time.RFC3339), ":", "-"))
	cols, err := baseline.ParseSchemaText(ordersCreateSQL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, r.schema, "orders.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:   ordersCreateSQL,
			baseline.MetaKeyBinlogFile:       "binlog.000007",
			baseline.MetaKeyBinlogPos:        "900",
			baseline.MetaKeyCutEventID:       "2",
			baseline.MetaKeySnapshotProducer: "reconstruct",
			"bintrail.snapshot_timestamp":    at.UTC().Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range [][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}} {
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
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 1, 1000, T.Add(40*time.Minute), "2", `{"id":2,"status":"D"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 2, 1100, T.Add(41*time.Minute), "3", `{"id":3,"status":"E"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 3, 1200, T.Add(50*time.Minute), "1", `{"id":1,"status":"G"}`)
	base, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if got, want := lagState(t, base, false), []string{"1=G", "2=D", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
}

// readState is lagState for a table that may have no chain beside its file
// even with deltas on: one carried forward as the full read left it has
// none, and is read as the read itself, as the views read it (#1918).
func readState(t *testing.T, base string, deltas bool) []string {
	t.Helper()
	if deltas {
		chain, err := baseline.ListTableDelta(t.Context(), base)
		if err != nil {
			t.Fatal(err)
		}
		deltas = chain != nil
	}
	return lagState(t, base, deltas)
}

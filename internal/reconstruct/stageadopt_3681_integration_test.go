//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3681, step 3, through ReconstructTables and a real index: the wiring of
// resumeTable into ReconstructTable (the base, its time and footer, no chain,
// the fetch from pair N's anchor), and the window read again from the index
// after an adoption.

type adoptIndex struct {
	db           *sql.DB
	root, stages string
	ev           func(start uint64, at time.Time, evType uint8, pk, after string)
	check        func(t *testing.T, want []string, when string, at time.Time)
	run          func(at time.Time, staged bool) ([]*reconstruct.TableReport, error)
}

func newAdoptIndex(t *testing.T, h0 time.Time) adoptIndex {
	t.Helper()
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	db, dbName := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	dsn := testutil.BaseDSN() + "/" + dbName
	const schema = "shop"
	seedOrdersSnapshot(t, db, schema, h0)
	x := adoptIndex{db: db, root: t.TempDir(), stages: t.TempDir()}
	seedSourceBaseline(t, x.root, h0, schema)
	x.ev = func(start uint64, at time.Time, evType uint8, pk, after string) {
		var afterJSON, before []byte
		if after != "" {
			afterJSON = []byte(after)
		}
		if evType == 3 {
			before = []byte(`{"id":` + pk + `,"status":"gone"}`)
		}
		testutil.InsertEvent(t, db, "binlog.000001", start, start+100, at.Format("2006-01-02 15:04:05"),
			nil, schema, "orders", evType, pk, nil, before, afterJSON)
	}
	x.check = func(t *testing.T, want []string, when string, at time.Time) {
		t.Helper()
		p, _, _, err := reconstruct.FindBaseline(ctx, x.root, schema, "orders", at)
		if err != nil {
			t.Fatalf("%s: FindBaseline: %v", when, err)
		}
		if got := readOrdersState(t, p); !equalStrings(got, want) {
			t.Fatalf("%s: state = %v, want %v", when, got, want)
		}
	}
	x.run = func(at time.Time, staged bool) ([]*reconstruct.TableReport, error) {
		cfg := reconstruct.FullTableConfig{
			IndexDSN: dsn, BaselineSrc: x.root, Tables: []string{schema + ".orders"},
			At: at, OutputDir: x.root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: true,
		}
		if staged {
			cfg.StagedRoot = x.stages
		}
		return reconstruct.ReconstructTables(ctx, cfg)
	}
	return x
}

func stageNewest(t *testing.T, root, stages string, at time.Time) string {
	t.Helper()
	ctx := context.Background()
	base, _, _, err := reconstruct.FindBaseline(ctx, root, "shop", "orders", at)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := reconstruct.PlanRewrite(ctx, reconstruct.RewritePlanInput{
		Schema: "shop", Table: "orders", BasePath: base, At: at,
		PKCols: []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "int"}},
	})
	if err != nil {
		t.Fatalf("PlanRewrite: %v", err)
	}
	dir, err := reconstruct.StageRewrite(ctx, plan, reconstruct.StageConfig{Root: stages})
	if err != nil {
		t.Fatalf("StageRewrite: %v", err)
	}
	return dir
}

func TestReconstructParquet_adoptsStagedRewrite_3681(t *testing.T) {
	h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
	x := newAdoptIndex(t, h0)
	ev, check, run, root, stages := x.ev, x.check, x.run, x.root, x.stages
	mustRun := func(a time.Time, staged bool) *reconstruct.TableReport {
		t.Helper()
		reps, err := run(a, staged)
		if err != nil || len(reps) != 1 {
			t.Fatalf("ReconstructTables(at=%s): %d reports, %v", a.Format(time.RFC3339), len(reps), err)
		}
		return reps[0]
	}
	ev(100, at(5), 2, "1", `{"id":1,"status":"A"}`)
	mustRun(at(10), false)
	ev(200, at(15), 3, "2", "")
	mustRun(at(20), false)
	stage := stageNewest(t, root, stages, at(20))
	ev(300, at(25), 1, "4", `{"id":4,"status":"D"}`)
	mustRun(at(30), false)
	ev(400, at(31), 2, "1", `{"id":1,"status":"A2"}`)
	rep := mustRun(at(32), true)
	if rep.DeltaStagedAdopted != stage || rep.DeltaSeq != 0 || !rep.DeltaPairWritten {
		t.Fatalf("report = %+v, want the stage adopted with pair 0 over it", rep)
	}
	if !rep.ArithmeticChecked || len(rep.ArithmeticProblems) != 0 {
		t.Fatalf("arithmetic: %v", rep.ArithmeticProblems)
	}
	// Pair 2's insert (position 300) is after pair 1's cut: read again from
	// the index, not carried.
	check(t, []string{"1=A2", "3=shipped", "4=D"}, "after the adoption", at(32))
	base, since, _, err := reconstruct.FindBaseline(context.Background(), root, "shop", "orders", at(32))
	if err != nil {
		t.Fatal(err)
	}
	a, _ := os.Stat(filepath.Join(stage, "shop", "orders.parquet"))
	b, _ := os.Stat(base)
	if !os.SameFile(a, b) || !since.Equal(at(20)) {
		t.Fatalf("the new snapshot's base is not the stage's file, or its chain does not start at pair 1 (%s)", since)
	}
	ev(500, at(33), 3, "3", "")
	rep = mustRun(at(34), true)
	if rep.DeltaStagedAdopted != "" || rep.DeltaSeq != 1 {
		t.Fatalf("report after = %+v", rep)
	}
	check(t, []string{"1=A2", "4=D"}, "the refresh after", at(34))
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the adopted stage is still there after the next refresh: %v", err)
	}
}

// An hour rotated out of the index, unarchived, inside the window an
// adoption reads again: the table is refused with the gap, or published with
// every event; never folded short over the hole. A refused refresh keeps the
// stage, and the lag bound removes it.
func TestReconstructParquet_adoptionOverARotatedHour_3681(t *testing.T) {
	h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
	x := newAdoptIndex(t, h0)
	ev, check, run, root, stages := x.ev, x.check, x.run, x.root, x.stages
	mustRun := func(a time.Time, staged bool) {
		t.Helper()
		if _, err := run(a, staged); err != nil {
			t.Fatalf("ReconstructTables(at=%s): %v", a.Format(time.RFC3339), err)
		}
	}
	ev(100, at(35), 2, "1", `{"id":1,"status":"A"}`)
	mustRun(at(40), false)
	ev(200, at(45), 3, "2", "")
	mustRun(at(50), false)
	stage := stageNewest(t, root, stages, at(50))
	// After pair 1, inside h0: only the index has it once pair 1 is adopted.
	ev(300, at(55), 1, "4", `{"id":4,"status":"D"}`)
	ev(400, at(62), 2, "1", `{"id":1,"status":"A2"}`)
	mustRun(at(63), false)
	check(t, []string{"1=A2", "3=shipped", "4=D"}, "before the rotation", at(63))

	if _, err := x.db.Exec("ALTER TABLE binlog_events DROP PARTITION " + indexer.PartitionName(h0)); err != nil {
		t.Fatalf("drop the partition of %s: %v", h0, err)
	}
	ev(500, at(63).Add(30*time.Second), 2, "3", `{"id":3,"status":"S2"}`)
	reps, err := run(at(64), true)
	var gap *query.GapError
	switch {
	case err != nil:
		if !errors.As(err, &gap) {
			t.Fatalf("the refresh over a rotated hour failed with something other than the gap: %v", err)
		}
		t.Logf("refused with the gap: %v", err)
		if _, serr := os.Stat(filepath.Join(stage, "shop", "orders.parquet")); serr != nil {
			t.Fatalf("a refused adopting refresh removed the stage: %v", serr)
		}
		// The refusal does not repeat for ever: once pair 1 is older than
		// rewriteMaxLag the stage is removed, and the table is folded from
		// its chain, as without the stage, which does not read the hole.
		ev(600, at(65).Add(30*time.Second), 1, "5", `{"id":5,"status":"E"}`)
		reps, err := run(at(66), true)
		if err != nil || len(reps) != 1 || reps[0].DeltaStagedAdopted != "" {
			t.Fatalf("the refresh past the lag: %v (%d reports)", err, len(reps))
		}
		if _, serr := os.Stat(stage); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("the stage past the lag is still there: %v", serr)
		}
		check(t, []string{"1=A2", "3=S2", "4=D", "5=E"}, "past the lag", at(66))
	default:
		if len(reps) != 1 {
			t.Fatalf("%d reports", len(reps))
		}
		check(t, []string{"1=A2", "3=S2", "4=D"}, "published over the rotated hour", at(64))
		t.Logf("published, adopted %q", reps[0].DeltaStagedAdopted)
	}
}

// The refusals over the window keep the window the table had before the
// stage: from the chain's start, not from pair N. A TRUNCATE between the base
// and pair 1 that the index records only after pair 1 was written (capture
// behind), or a capture loss stamped there, refuses the adopting refresh as
// it refuses the refresh without the stage; checked from pair 1 they would be
// outside the window, and the adopted table would keep rows the TRUNCATE
// removed, or hide the loss.
func TestReconstructParquet_adoptionKeepsTheRefusalWindow_3681(t *testing.T) {
	for _, c := range []struct {
		name, want string
		record     func(t *testing.T, x adoptIndex, at func(int) time.Time)
	}{
		{"a TRUNCATE recorded late", "TRUNCATE", func(t *testing.T, x adoptIndex, at func(int) time.Time) {
			testutil.MustExec(t, x.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
				VALUES (?, 'binlog.000001', 250, 'shop', 'orders', 'TRUNCATE TABLE', 'TRUNCATE TABLE orders')`,
				at(16).Format("2006-01-02 15:04:05"))
		}},
		{"a capture loss stamped late", "purged", func(t *testing.T, x adoptIndex, at func(int) time.Time) {
			testutil.MustExec(t, x.db, `INSERT INTO stream_state
				(id, mode, binlog_file, binlog_position, gtid_set, events_indexed, last_checkpoint, server_id, gap_lost_at, gap_lost_detail)
				VALUES (1, 'position', 'binlog.000001', 900, '', 4, NOW(), 1, ?, ?)`,
				at(12).Format("2006-01-02 15:04:05"), "source binlogs purged before the stream caught up")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
			x := newAdoptIndex(t, h0)
			mustRun := func(a time.Time) {
				t.Helper()
				if _, err := x.run(a, false); err != nil {
					t.Fatalf("ReconstructTables(at=%s): %v", a.Format(time.RFC3339), err)
				}
			}
			x.ev(100, at(5), 2, "1", `{"id":1,"status":"A"}`)
			mustRun(at(10))
			x.ev(300, at(15), 3, "2", "")
			mustRun(at(20))
			stage := stageNewest(t, x.root, x.stages, at(20))
			x.ev(500, at(25), 1, "4", `{"id":4,"status":"D"}`)
			mustRun(at(30))
			c.record(t, x, at)
			x.ev(700, at(31), 2, "1", `{"id":1,"status":"A2"}`)
			if _, err := x.run(at(32), false); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("fixture: the refresh without the stage is not refused for %q: %v", c.want, err)
			}
			// Another instant: a refused run may leave its folder behind.
			reps, err := x.run(at(33), true)
			if err == nil {
				t.Fatalf("the adopting refresh was not refused (adopted %q)", reps[0].DeltaStagedAdopted)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the adopting refresh was refused for another reason than %q: %v", c.want, err)
			}
			t.Logf("refused: %v", err)
			if _, serr := os.Stat(filepath.Join(stage, "shop", "orders.parquet")); serr != nil {
				t.Fatalf("a refused refresh removed the stage: %v", serr)
			}
		})
	}
}

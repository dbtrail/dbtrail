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
	dsn          string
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
	x := adoptIndex{db: db, dsn: dsn, root: t.TempDir(), stages: t.TempDir()}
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
// adoption reads again: the table is refused with the gap, never folded short
// over the hole. The refusal names the stage and both starts of the window,
// the stage is removed, and the next refresh, folding the table from its
// chain as without the stage, reads no hole and publishes it whole.
func TestReconstructParquet_adoptionOverARotatedHour_3681(t *testing.T) {
	h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
	x := newAdoptIndex(t, h0)
	ev, check, run, root, stages := x.ev, x.check, x.run, x.root, x.stages
	mustRun := func(a time.Time, staged bool) []*reconstruct.TableReport {
		t.Helper()
		reps, err := run(a, staged)
		if err != nil || len(reps) != 1 {
			t.Fatalf("ReconstructTables(at=%s): %d reports, %v", a.Format(time.RFC3339), len(reps), err)
		}
		return reps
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
	_, err := run(at(64), true)
	var gap *query.GapError
	if !errors.As(err, &gap) {
		t.Fatalf("the adopting refresh over a rotated hour: %v, want the gap", err)
	}
	for _, want := range []string{stage, "read the changes from " + at(50).Format(time.RFC3339),
		"reads them from " + at(63).Format(time.RFC3339), "the stage is removed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	t.Logf("refused: %v", err)
	if _, serr := os.Stat(stage); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("the stage of a refused adoption is still there: %v", serr)
	}
	ev(600, at(64).Add(30*time.Second), 1, "5", `{"id":5,"status":"E"}`)
	reps := mustRun(at(65), true)
	if reps[0].DeltaStagedAdopted != "" {
		t.Fatalf("the refresh after adopted %q", reps[0].DeltaStagedAdopted)
	}
	check(t, []string{"1=A2", "3=S2", "4=D", "5=E"}, "the refresh after the refusal", at(65))
}

// The refusals over the window keep the window the table had before the
// stage: from the chain's start, not from pair N. A TRUNCATE between the base
// and pair 1 that the index records only after pair 1 was written (capture
// behind), or a capture loss stamped there, refuses the adopting refresh as
// it refuses the refresh without the stage; checked from pair 1 they would be
// outside the window, and the adopted table would keep rows the TRUNCATE
// removed, or hide the loss. The refused adoption removes the stage.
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
			if !strings.Contains(err.Error(), stage) {
				t.Fatalf("the refusal does not name the stage it adopted: %v", err)
			}
			// A refused adoption removes the stage: the next refresh is
			// refused as the refresh without it is, for the same reason.
			if _, serr := os.Stat(stage); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("the stage of a refused adoption is still there: %v", serr)
			}
			if _, err := x.run(at(34), true); err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "staged rewrite") {
				t.Fatalf("the refresh after: %v, want the refusal for %q without a stage", err, c.want)
			}
		})
	}
}

// adoptByIDRig is renumberRig with deltas on (a dump, pair 0 at T folding
// event 10) plus pair 1 at T+1h, whose window holds two changes of one row
// whose ids and positions disagree: id 18 at binlog.000009:5000, id 20 at
// binlog.000007:300. Read by id (#3497) the row ends D; by position, Z.
// stages holds a stage of pair 1.
func adoptByIDRig(t *testing.T, stage bool) (r *floorRig, T time.Time, stages, dir string) {
	t.Helper()
	r, T = renumberRig(t, true, false)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 18, 5000, T.Add(12*time.Minute), "2", `{"id":2,"status":"Z"}`)
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 20, 300, T.Add(10*time.Minute), "2", `{"id":2,"status":"D"}`)
	base, _, err := r.refreshErr(T.Add(time.Hour), true, false)
	if err != nil {
		t.Fatalf("pair 1: %v", err)
	}
	if got := cutIDOf(t, base, true); got != 20 {
		t.Fatalf("fixture: pair 1's cut by id = %d, want 20", got)
	}
	if got, want := lagState(t, base, true), []string{"1=A", "2=D", "3=shipped"}; !equalStrings(got, want) {
		t.Fatalf("fixture: pair 1 published %v, want %v", got, want)
	}
	stages = t.TempDir()
	if stage {
		dir = stageNewest(t, r.root, stages, T.Add(time.Hour))
	}
	return r, T, stages, dir
}

// An adoption over a chain read by id (#3497): the window from pair 1 is read
// by id from pair 1's cut by id. A change capture indexed after that cut
// whose position sorts before pair 1's anchor (another node's lower-numbered
// file) is applied, the row pair 1 holds stays as pair 1 left it, and pair 0
// of the new chain records the run's cut by id.
func TestReconstructParquet_adoptionReadsTheWindowByID_3681(t *testing.T) {
	r, T, stages, stage := adoptByIDRig(t, true)
	// Another node's file, numbered below every file pair 1 saw: by position
	// it sorts before pair 1's anchor, by id it is after pair 1's cut.
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000005", 30, 900, T.Add(62*time.Minute), "3", `{"id":3,"status":"late"}`)
	base, rep, err := r.refreshWith(T.Add(65*time.Minute), true, false, func(c *reconstruct.FullTableConfig) { c.StagedRoot = stages })
	if err != nil {
		t.Fatalf("adopting refresh: %v", err)
	}
	if rep.DeltaStagedAdopted != stage || rep.DeltaSeq != 0 {
		t.Fatalf("report = %+v, want the stage adopted", rep)
	}
	// Read by position from the anchor of B', event 30 is before it: 3 would
	// stay shipped, or the read be refused.
	if got, want := lagState(t, base, true), []string{"1=A", "2=D", "3=late"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
	if got := cutIDOf(t, base, true); got != 30 {
		t.Fatalf("pair 0's cut by id = %d, want the run's 30", got)
	}
}

// A change of source server recorded after pair N, over a chain whose base
// a refresh did not write (here a file that names no producer, as a dump
// read by an older build): the refresh without the stage does not ask about
// it, and the adopting refresh does not either, though B' is a refresh's
// file. Both publish the same table.
func TestReconstructParquet_adoptionOverADumpChainAfterAServerChange_3681(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "without the stage", true: "with the stage"}[staged], func(t *testing.T) {
			r, T, stages, stage := adoptByIDRig(t, staged)
			testutil.MustExec(t, r.db, serverChangeSQL, "server_uuid", uuidA, uuidB, T.Add(62*time.Minute).Unix())
			insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 6000, T.Add(63*time.Minute), "3", `{"id":3,"status":"after"}`)
			base, rep, err := r.refreshWith(T.Add(65*time.Minute), true, false, func(c *reconstruct.FullTableConfig) {
				if staged {
					c.StagedRoot = stages
				}
			})
			if err != nil {
				t.Fatalf("refresh after the server change: %v", err)
			}
			if rep.DeltaStagedAdopted != stage {
				t.Fatalf("adopted %q, want %q", rep.DeltaStagedAdopted, stage)
			}
			if got, want := lagState(t, base, true), []string{"1=A", "2=D", "3=after"}; !equalStrings(got, want) {
				t.Fatalf("published %v, want %v", got, want)
			}
		})
	}
}

// A column added between the base and pair 1 that the index records only
// after pair 1 was written (#3520): the refresh plans the column from the
// base's window, with or without a stage, rewrites the table, and publishes
// the same rows with the column filled in.
func TestFold_addedColumnOverAnAdoptedBase_3681(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "without the stage", true: "with the stage"}[staged], func(t *testing.T) {
			f := newFold3520(t)
			stages := t.TempDir()
			run := func(at time.Duration, withStage bool) []*reconstruct.TableReport {
				t.Helper()
				cfg := reconstruct.FullTableConfig{
					IndexDSN: f.dsn, BaselineSrc: f.root, Tables: []string{"shop.orders"},
					At: f.h0.Add(at), OutputDir: f.root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: true,
				}
				if withStage {
					cfg.StagedRoot = stages
				}
				reps, failures, err := reconstruct.ReconstructTablesDetailed(context.Background(), cfg)
				if err != nil || len(failures) > 0 || len(reps) != 1 {
					t.Fatalf("run at %s: err=%v failures=%+v reports=%d", at, err, failures, len(reps))
				}
				return reps
			}
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b1"}`)
			run(8*time.Minute, false)
			f.event(t, 9*time.Minute, 300, 2, "1", `{"id":1,"status":"a1"}`)
			testutil.InsertEvent(t, f.db, "binlog.000001", 500, 600, f.stamp(9*time.Minute+30*time.Second), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))
			run(12*time.Minute, false)
			stage := ""
			if staged {
				stage = stageNewest(t, f.root, stages, f.h0.Add(12*time.Minute))
			}
			// The ADD, at binlog.000001:450 inside pair 1's window, recorded now.
			f.ddl(t, 9*time.Minute+45*time.Second, 450, addFlag3520, 2)
			f.snapshot(t, 2, 9*time.Minute+45*time.Second, true)
			f.event(t, 13*time.Minute, 700, 2, "3", `{"id":3,"flag":9,"status":"c-after"}`)
			reps := run(14*time.Minute, staged)
			if reps[0].DeltaStagedAdopted != stage || !strings.Contains(reps[0].DeltaCompacted, "flag added") {
				t.Fatalf("report: adopted %q, compacted %q; want %q and the table rewritten for the column",
					reps[0].DeltaStagedAdopted, reps[0].DeltaCompacted, stage)
			}
			got, create := f.state(t, 14*time.Minute)
			if want := []string{"1=5/a1", "2=5/b1", "3=9/c-after", "4=5/d"}; !equalStrings(got, want) {
				t.Fatalf("state = %v, want %v", got, want)
			}
			if !strings.Contains(create, "`flag` int NOT NULL DEFAULT '5'") {
				t.Fatalf("published CREATE TABLE lacks flag:\n%s", create)
			}
		})
	}
}

// The other direction of the source-change gate (C1): over a base a refresh
// wrote (Producer reconstruct), the change of source server is asked about
// from where the fetch starts, and an adoption starts it earlier, at pair N.
// A change recorded late (after the refresh that wrote the pair after N had
// already looked) inside [pair N, the newest pair] is not seen by the refresh
// without the stage, which reads from the newest pair, and refuses the
// adopting one, which reads from pair N: the same as a refresh right after
// pair N would have, since that is the window it reads again. The refusal
// names the stage and removes it, and the next refresh publishes the table
// the refresh without the stage publishes.
func TestReconstructParquet_adoptionWidensTheSourceCheck_3681(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "without the stage", true: "with the stage"}[staged], func(t *testing.T) {
			h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			at := func(m int) time.Time { return h0.Add(time.Duration(m) * time.Minute) }
			x := newAdoptIndex(t, h0)
			run := func(a time.Time, stagedRoot bool, floor time.Time) ([]*reconstruct.TableReport, error) {
				cfg := reconstruct.FullTableConfig{
					IndexDSN: x.dsn, BaselineSrc: x.root, Tables: []string{"shop.orders"},
					At: a, OutputDir: x.root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: true,
					ChainStartFloor: floor,
				}
				if stagedRoot {
					cfg.StagedRoot = x.stages
				}
				return reconstruct.ReconstructTables(context.Background(), cfg)
			}
			must := func(a time.Time, stagedRoot bool, floor time.Time) *reconstruct.TableReport {
				t.Helper()
				reps, err := run(a, stagedRoot, floor)
				if err != nil || len(reps) != 1 {
					t.Fatalf("ReconstructTables(at=%s): %d reports, %v", a.Format(time.RFC3339), len(reps), err)
				}
				return reps[0]
			}
			x.ev(100, at(5), 2, "1", `{"id":1,"status":"A"}`)
			must(at(10), false, time.Time{})
			// The floor past the chain's start: the table is written in full by
			// the refresh, and its base is a refresh's from here on.
			x.ev(200, at(12), 3, "2", "")
			if rep := must(at(15), false, at(1)); rep.DeltaCompacted == "" {
				t.Fatalf("fixture: the table was not rewritten: %+v", rep)
			}
			x.ev(300, at(17), 1, "4", `{"id":4,"status":"D"}`)
			must(at(20), false, time.Time{}) // pair 1
			stage := ""
			if staged {
				stage = stageNewest(t, x.root, x.stages, at(20))
			}
			x.ev(400, at(23), 2, "1", `{"id":1,"status":"A2"}`)
			must(at(25), false, time.Time{}) // pair 2
			// Recorded now, stamped between pair 1 and pair 2.
			testutil.MustExec(t, x.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, detected_at)
				VALUES ('b1', 'server_uuid', ?, ?, FROM_UNIXTIME(?))`, uuidA, uuidB, at(22).Unix())
			x.ev(500, at(26), 1, "5", `{"id":5,"status":"E"}`)
			want := []string{"1=A2", "3=shipped", "4=D", "5=E"}
			if !staged {
				must(at(28), false, time.Time{})
				x.check(t, want, "without the stage", at(28))
				return
			}
			_, err := run(at(28), true, time.Time{})
			if !errors.Is(err, reconstruct.ErrBinlogRenumbered) || !strings.Contains(err.Error(), stage) {
				t.Fatalf("the adopting refresh: %v, want the source-replaced refusal naming the stage", err)
			}
			t.Logf("refused: %v", err)
			if _, serr := os.Stat(stage); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("the stage of a refused adoption is still there: %v", serr)
			}
			if rep := must(at(29), true, time.Time{}); rep.DeltaStagedAdopted != "" {
				t.Fatalf("the refresh after adopted %q", rep.DeltaStagedAdopted)
			}
			x.check(t, want, "the refresh after the refusal", at(29))
		})
	}
}

// A panic in a table's run after it took its base from a stage, through the
// real fold: the table fails with the StagedAdoptionError (naming the panic)
// and the stage is gone, so the next refresh runs as it would without it
// instead of taking the same stage again.
func TestReconstructParquet_aPanicAfterTheAdoptionRemovesTheStage_3681(t *testing.T) {
	r, T, stages, stage := adoptByIDRig(t, true)
	restore := reconstruct.SetAfterAdoptionHookForTest(func(string, string) { panic("boom after the adoption") })
	defer restore()
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 6000, T.Add(62*time.Minute), "3", `{"id":3,"status":"late"}`)
	cfg := reconstruct.FullTableConfig{
		IndexDSN: r.dsn, BaselineSrc: r.root, Tables: []string{r.schema + ".orders"},
		At: T.Add(65 * time.Minute), OutputDir: r.root, OutputFormat: reconstruct.OutputFormatParquet,
		TableDeltas: true, StagedRoot: stages,
	}
	_, failures, _ := reconstruct.ReconstructTablesDetailed(r.ctx, cfg)
	if len(failures) != 1 {
		t.Fatalf("failures = %+v, want the table failed", failures)
	}
	var ae *reconstruct.StagedAdoptionError
	if !errors.As(failures[0].Err, &ae) || ae.Table != "orders" || !strings.Contains(failures[0].Err.Error(), "boom after the adoption") {
		t.Fatalf("the table's failure is %v, want a StagedAdoptionError naming the panic", failures[0].Err)
	}
	if _, err := os.Stat(stage); !os.IsNotExist(err) {
		t.Fatalf("the stage %s is still there (err %v)", stage, err)
	}
}

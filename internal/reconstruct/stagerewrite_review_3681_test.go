package reconstruct

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/query"
)

// Cases the first review of #3681 step 2 asked for.

// A base under a manifest whose bytes change after the plan: the stage
// refuses on the snapshot's integrity check and leaves nothing. The change
// is a byte inside a value, which every reader would otherwise read back as
// a plausible row, on both sides of the comparison alike.
func TestStageRewrite_baseIntegrity_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	if err := baselineintegrity.WriteManifest(filepath.Dir(filepath.Dir(base))); err != nil {
		t.Fatal(err)
	}
	baselineintegrity.ForgetVerified()
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(b, []byte("alpha"))
	if i < 0 {
		t.Fatal("fixture: no value to damage in the base")
	}
	b[i+4] = 'b' // "alphb": same length, still a valid file
	if err := os.WriteFile(base, b, 0o644); err != nil {
		t.Fatal(err)
	}
	ageFile(t, base)
	_, err = StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if !errors.Is(err, baselineintegrity.ErrIntegrity) {
		t.Fatalf("err = %v, want the integrity refusal", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// A finished stage under the plan's StageDir name that was folded from
// another chain is not "already staged": it is removed and staged anew. A
// sidecar that cannot be read is an error, never "already staged".
func TestStageRewrite_anotherChainUnderTheSameName_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	dir, plan, err := planAndStage(t, base, pkColsIntID(), t0.Add(time.Hour), stages)
	if err != nil {
		t.Fatal(err)
	}
	// Same name, another lineage: the base it names is not this one.
	s := readStaged(t, dir)
	s.BaseSize++
	writeSidecar(t, dir, s)
	again, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if err != nil || again != dir {
		t.Fatalf("restaging over another chain's stage: dir %q err %v", again, err)
	}
	if got := readStaged(t, dir); got.lineage() != planLineage(plan) {
		t.Errorf("the stage left is not the plan's: %+v", got.lineage())
	}
	// And this one is now taken as staged.
	if _, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages}); !errors.Is(err, ErrRewriteStaged) {
		t.Errorf("staged again: %v", err)
	}
	// A sidecar that does not parse.
	if err := os.WriteFile(filepath.Join(dir, StagedMarkerFile), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if err == nil || errors.Is(err, ErrRewriteStaged) || !strings.Contains(err.Error(), "sidecar cannot be read") {
		t.Errorf("an unreadable sidecar: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker)); err != nil {
		t.Errorf("the stage with an unreadable sidecar was removed: %v", err)
	}
}

func writeSidecar(t *testing.T, dir string, s StagedRewrite) {
	t.Helper()
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, StagedMarkerFile), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// A directory under the final name without _SUCCESS is not a stage: it is
// removed, and the stage goes ahead.
func TestStageRewrite_unfinishedDirectoryIsReplaced_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	final := StageDir(stages, plan)
	if err := os.MkdirAll(final, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(final, "leftover"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if err != nil || dir != final {
		t.Fatalf("dir %q err %v", dir, err)
	}
	if got := dirEntries(t, final); !slices.Equal(got, []string{StagedMarkerFile, baseline.SuccessMarker, "mydb"}) {
		t.Errorf("stage holds %v", got)
	}
}

// Pair N written without a row count (a build before #2505): the stage goes
// ahead on the comparison alone, and its sidecar says so.
func TestStageRewrite_pairWithoutRowCount_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := writeStampedBaseline(t, root, t0)
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	in := mergeInput{
		CreateTableSQL: zooCreateTableSQL, Schema: "mydb", Table: "orders", PKCols: pkColsIntID(),
		Changes: changeMap(ins(9, "nine")), SnapshotAt: t0.Add(time.Minute),
		Cut:            &query.BinlogPos{File: "binlog.000009", Pos: 100},
		SourceBaseline: baselineMeta{Path: base, Time: t0, Metadata: bmeta},
	}
	if _, err := writeTableDelta(context.Background(), tableDeltaInput{merge: in, basePath: base, baseMeta: bmeta, seq: 0, chainStart: t0, rowsAfter: -1}); err != nil {
		t.Fatal(err)
	}
	d, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || d == nil || d.Meta.DeltaRows != -1 {
		t.Fatalf("fixture: %+v %v", d, err)
	}
	dir, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(time.Hour), stages)
	if err != nil {
		t.Fatal(err)
	}
	if s := readStaged(t, dir); s.RowCountChecked || s.DeltaRows != -1 || s.Rows != 4 || !s.Verdict.Match {
		t.Errorf("sidecar = %+v", s)
	}
}

// A context cancelled in the middle of a stage leaves nothing.
func TestStageRewrite_cancelledLeavesNothing_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prev := stageBeforeCompare
	t.Cleanup(func() { stageBeforeCompare = prev })
	stageBeforeCompare = func(string) { cancel() }
	_, err = StageRewrite(ctx, plan, StageConfig{Root: stages})
	if !errors.Is(err, context.Canceled) && (err == nil || !strings.Contains(err.Error(), "context canceled")) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a cancelled stage left %v", got)
	}
}

// The writer's own row count is checked against B': a writer that reports
// rows it did not write is refused even when B' matches its chain.
func TestStageRewrite_writerRowCountIsChecked_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	prev := stageAfterWrite
	t.Cleanup(func() { stageAfterWrite = prev })
	stageAfterWrite = func(_ string, rep *TableReport) error { rep.RowsWritten++; return nil }
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(time.Hour), stages)
	if err == nil || !strings.Contains(err.Error(), "the writer reports 5 rows and the rewritten file holds 4") {
		t.Fatalf("err = %v", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// The footer of B' is read back and must say what the sidecar says: a file whose
// rows match but whose footer lost its anchor is refused.
func TestStageRewrite_footerIsReadBack_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	prev := stageAfterWrite
	t.Cleanup(func() { stageAfterWrite = prev })
	stageAfterWrite = func(path string, _ *TableReport) error {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return err
		}
		defer db.Close()
		tmp := path + ".tmp.parquet"
		// The same rows, the same types, a footer with one key of the
		// anchor changed and the others gone.
		q := fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s')) TO '%s' (FORMAT PARQUET, KV_METADATA {\"bintrail.binlog_pos\": '1'})", path, tmp)
		if _, err := db.Exec(q); err != nil {
			return err
		}
		return os.Rename(tmp, path)
	}
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(time.Hour), stages)
	if err == nil || !strings.Contains(err.Error(), "the rewritten file's footer records") {
		t.Fatalf("err = %v, want the footer refusal", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// deltaWindowNamed is deltaWindow for a table of any schema and name.
func deltaWindowNamed(t *testing.T, root, schema, table, prevBase string, prevDirTime time.Time, changes map[string]*query.ResultRow,
	at time.Time, cut *query.BinlogPos) string {
	t.Helper()
	bmeta, err := baseline.ReadParquetMetadata(prevBase)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := readTableDelta(context.Background(), prevBase, bmeta)
	if err != nil {
		t.Fatal(err)
	}
	chainStart := prevDirTime
	if prev != nil {
		chainStart = prev.Meta.DeltaChainStart
	}
	_, anchorMeta := fetchFloor(prevDirTime, bmeta, prev)
	snapDir := filepath.Join(root, SnapshotDirName(at))
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := tableDeltaPublish{
		cfg:    FullTableConfig{At: at, OutputFormat: OutputFormatParquet, TableDeltas: true, snapshotDir: snapDir, cut: cut},
		schema: schema, table: table, basePath: prevBase, chainStart: chainStart, baseMeta: bmeta, anchorMeta: anchorMeta,
		prev: prev, fold: foldOf(changes), pkCols: pkColsIntID(), streamCaptured: true,
	}
	if err := publishWithTableDelta(context.Background(), p, newTableReport(schema, table)); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(snapDir, schema, table+".parquet")
}

// Schema and table names with a quote and DuckDB's glob characters stage
// like any other: every path is read as that one file.
func TestStageRewrite_namesWithQuotesAndGlobs_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	for _, n := range []struct{ schema, table string }{{"my'db", "or'ders"}, {"my*db", "or?d[e]rs"}, {"db", "t*"}} {
		t.Run(n.schema+"."+n.table, func(t *testing.T) {
			root, stages := t.TempDir(), t.TempDir()
			rows, nulls := zooRows()
			base := filepath.Join(root, SnapshotDirName(t0), n.schema, n.table+".parquet")
			w, err := baseline.NewWriter(base, zooColumns(t), baseline.WriterConfig{Compression: "none", RowGroupSize: 10, Metadata: map[string]string{
				baseline.MetaKeyCreateTableSQL: zooCreateTableSQL, baseline.MetaKeyBinlogFile: "binlog.000007", baseline.MetaKeyBinlogPos: "4",
				baseline.MetaKeySnapshotTimestamp: t0.Format(time.RFC3339),
			}})
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range rows {
				if err := w.WriteRow(r, nulls[i]); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000009", Pos: pos} }
			first := deltaWindowNamed(t, root, n.schema, n.table, base, t0, changeMap(ins(9, "nine"), del(2)), t0.Add(time.Minute), cut(100))
			second := deltaWindowNamed(t, root, n.schema, n.table, first, t0.Add(time.Minute), changeMap(upd(9, "nine-v2")), t0.Add(2*time.Minute), cut(200))
			want := normRows(t, materializedState(t, second), nil)
			plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: n.schema, Table: n.table, BasePath: second, PKCols: pkColsIntID(), At: t0.Add(time.Hour)})
			if err != nil {
				t.Fatal(err)
			}
			dir, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages, DuckDBTuning: duckdbutil.Tuning{}})
			if err != nil {
				t.Fatal(err)
			}
			if got := normRows(t, filepath.Join(dir, n.schema, n.table+".parquet"), nil); !slices.Equal(got, want) || len(got) != 3 {
				t.Errorf("B' = %v\nwant %v", got, want)
			}
		})
	}
}

// A materialized copy that cannot be removed from the stage fails it: it
// would be renamed into place beside B'.
func TestStageRewrite_materializedCopyLeftFailsTheStage_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	prev := stageBeforeCleanup
	t.Cleanup(func() {
		stageBeforeCleanup = prev
		// Wherever the locked directory ended up (a broken check renames it
		// into place), give every directory back its write bit so the
		// temporary directory can be removed.
		_ = filepath.WalkDir(stages, func(p string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	})
	stageBeforeCleanup = func(materialized string) {
		// Its entries cannot be unlinked, so it stays.
		if err := os.Chmod(materialized, 0o555); err != nil {
			t.Error(err)
		}
	}
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(time.Hour), stages)
	if err == nil || !strings.Contains(err.Error(), "could not be removed from the stage") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(StageDir(stages, mustPlan(t, base, t0))); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a failed stage is under the final name: %v", err)
	}
}

func mustPlan(t *testing.T, base string, t0 time.Time) *RewritePlan {
	t.Helper()
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

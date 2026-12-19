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
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/keyidx"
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
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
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

// A finished stage under the plan's StageDir name whose sidecar names
// another lineage is not "already staged" and is not removed either (the plan
// may be the stale one): an error, and the stage stays as it was. Each field
// of the lineage on its own is enough. A sidecar that cannot be read is an
// error, never "already staged".
func TestStageRewrite_anotherChainUnderTheSameName_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	dir, plan, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err != nil {
		t.Fatal(err)
	}
	orig := readStaged(t, dir)
	for _, c := range []struct {
		field  string
		change func(*StagedRewrite)
	}{
		{"chain start", func(s *StagedRewrite) { s.ChainStart = s.ChainStart.Add(time.Second) }},
		{"base anchor", func(s *StagedRewrite) { s.BaseAnchor += "0" }},
		{"base size", func(s *StagedRewrite) { s.BaseSize++ }},
		{"seq", func(s *StagedRewrite) { s.Seq++ }},
		{"seq lo", func(s *StagedRewrite) { s.SeqLo++ }},
		{"pair name", func(s *StagedRewrite) {
			s.PairUpserts = filepath.Join(filepath.Dir(s.PairUpserts), "orders.000009.upserts.parquet")
		}},
		{"binlog file", func(s *StagedRewrite) { s.BinlogFile = "binlog.000010" }},
		{"binlog position", func(s *StagedRewrite) { s.BinlogPos++ }},
		{"cut event id", func(s *StagedRewrite) { s.CutEventID++ }},
		{"last event id", func(s *StagedRewrite) { s.LastEventID++ }},
	} {
		t.Run(c.field, func(t *testing.T) {
			s := orig
			c.change(&s)
			if s.lineage() == orig.lineage() {
				t.Fatalf("the change of %s does not reach the lineage", c.field)
			}
			writeSidecar(t, dir, s)
			_, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages})
			if err == nil || errors.Is(err, ErrRewriteStaged) || !strings.Contains(err.Error(), "a finished stage of another chain") {
				t.Errorf("err = %v", err)
			}
			if got := readStaged(t, dir); got.lineage() != s.lineage() {
				t.Errorf("the other chain's stage was replaced: %+v", got.lineage())
			}
		})
	}
	// Put back: taken as staged again.
	writeSidecar(t, dir, orig)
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

// A quiet refresh carries the chain into a new snapshot unchanged: the plan
// over the new snapshot's base is the same lineage, and the stage made from
// the old snapshot is taken as staged and left alone.
func TestStageRewrite_quietRefreshKeepsTheStage_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	s1 := stageZooChain(t, root, t0, nil)
	dir, plan1, err := planAndStage(t, s1, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err != nil {
		t.Fatal(err)
	}
	before := readStaged(t, dir)
	s2, rep, err := deltaWindow(t, root, s1, t0.Add(2*time.Minute), changeMap(), t0.Add(3*time.Minute), &query.BinlogPos{File: "binlog.000009", Pos: 200}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DeltaPairWritten || rep.DeltaCompacted != "" || s2 == s1 {
		t.Fatalf("fixture: the refresh was not quiet (pair written %v, rewritten %q, base %s)", rep.DeltaPairWritten, rep.DeltaCompacted, s2)
	}
	plan2, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: s2, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if plan2.delta.Chain.Last().Upserts == plan1.delta.Chain.Last().Upserts || StageDir(stages, plan2) != dir {
		t.Fatalf("fixture: pair N is not rebound under the new snapshot (%s), or the stage is not named the same", plan2.delta.Chain.Last().Upserts)
	}
	if _, err := StageRewrite(context.Background(), plan2, StageConfig{Root: stages}); !errors.Is(err, ErrRewriteStaged) {
		t.Fatalf("err = %v, want ErrRewriteStaged", err)
	}
	if after := readStaged(t, dir); !after.Finished.Equal(before.Finished) || after.CRC32C != before.CRC32C {
		t.Errorf("the stage was rewritten: %+v", after)
	}
}

// A call that loses the rename to something that is not a finished stage of
// its lineage gets a plain error, never ErrRewriteStaged, and what is there
// stays.
func TestStageRewrite_lostRenameToSomethingElse_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name  string
		place func(t *testing.T, other, final string)
		want  string
	}{
		{"another lineage", func(t *testing.T, other, final string) {
			s := readStaged(t, other)
			s.BaseSize++
			writeSidecar(t, other, s)
			if err := os.Rename(other, final); err != nil {
				t.Fatal(err)
			}
		}, "a finished stage of another chain"},
		{"unfinished", func(t *testing.T, _, final string) {
			if err := os.MkdirAll(final, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(final, "leftover"), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "it is unfinished"},
		{"unreadable sidecar", func(t *testing.T, other, final string) {
			if err := os.WriteFile(filepath.Join(other, StagedMarkerFile), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(other, final); err != nil {
				t.Fatal(err)
			}
		}, "sidecar cannot be read"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, stages, others := t.TempDir(), t.TempDir(), t.TempDir()
			base := stageZooChain(t, root, t0, nil)
			other, plan, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), others)
			if err != nil {
				t.Fatal(err)
			}
			final := StageDir(stages, plan)
			prev, prevLost := stageBeforeCompare, stageLostRename
			t.Cleanup(func() { stageBeforeCompare, stageLostRename = prev, prevLost })
			stageBeforeCompare = func(string) { c.place(t, other, final) }
			lost := false
			stageLostRename = func() { lost = true }
			_, err = StageRewrite(context.Background(), plan, StageConfig{Root: stages})
			if err == nil || errors.Is(err, ErrRewriteStaged) || lost || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v (lost rename %v), want a plain error saying %q", err, lost, c.want)
			}
			got := dirEntries(t, final)
			if len(got) == 0 {
				t.Errorf("what was under the final name was removed")
			}
			for _, e := range dirEntries(t, filepath.Dir(final)) {
				if e != filepath.Base(final) {
					t.Errorf("left beside the stage: %s", e)
				}
			}
		})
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
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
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
	dir, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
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
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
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
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err == nil || !strings.Contains(err.Error(), "the writer reports 5 rows and the rewritten file holds 4") || !errors.Is(err, ErrRewriteMismatch) {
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
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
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
			plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: n.schema, Table: n.table, BasePath: second, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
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
	if os.Geteuid() == 0 {
		t.Skip("a directory without its write bit does not stop root from removing its entries")
	}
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
	_, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err == nil || !strings.Contains(err.Error(), "could not be removed from the stage") || !strings.Contains(err.Error(), "it is still there") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(StageDir(stages, mustPlan(t, base, t0))); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a failed stage is under the final name: %v", err)
	}
}

func mustPlan(t *testing.T, base string, t0 time.Time) *RewritePlan {
	t.Helper()
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// A byte changed inside a value of a pair after the plan is refused on the
// snapshot's integrity check, and the stage leaves nothing.
func TestStageRewrite_pairIntegrity_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	if err := baselineintegrity.WriteManifest(filepath.Dir(filepath.Dir(base))); err != nil {
		t.Fatal(err)
	}
	baselineintegrity.ForgetVerified()
	plan := mustPlan(t, base, t0)
	pair := plan.delta.Chain.Files[1].Upserts
	b, err := os.ReadFile(pair)
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(b, []byte("nine-v2"))
	if i < 0 {
		t.Fatalf("fixture: no value to damage in %s", pair)
	}
	b[i+5] = 'x' // "nine-x2": same length, still a valid file
	if err := os.WriteFile(pair, b, 0o644); err != nil {
		t.Fatal(err)
	}
	ageFile(t, pair)
	_, err = StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if !errors.Is(err, baselineintegrity.ErrIntegrity) {
		t.Fatalf("err = %v, want the integrity refusal", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// The chain read during the fold is the one planned: a pair N whose footer
// or a chain whose size changed by then fails the stage.
func TestStageRewrite_chainChangedDuringTheFold_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name   string
		change func(t *testing.T, plan *RewritePlan)
		want   string
	}{
		{"pair N's footer", func(t *testing.T, plan *RewritePlan) {
			// Pair 0's upserts in pair N's place: another sequence.
			b, err := os.ReadFile(plan.delta.Chain.Files[0].Upserts)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(plan.delta.Chain.Last().Upserts, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}, "its footer is not the one planned"},
		{"the chain's size", func(t *testing.T, plan *RewritePlan) {
			f, err := os.OpenFile(plan.delta.Chain.Files[0].Posdel, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
		}, "the chain changed while the stage was folded"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, stages := t.TempDir(), t.TempDir()
			base := stageZooChain(t, root, t0, nil)
			plan := mustPlan(t, base, t0)
			prev := stageBeforeCleanup
			t.Cleanup(func() { stageBeforeCleanup = prev })
			stageBeforeCleanup = func(string) { c.change(t, plan) }
			_, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
			if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
				t.Errorf("a failed stage left %v", got)
			}
		})
	}
}

// "Could not look" is not a refusal: a base that is not there or whose
// footer cannot be read is an error that does not wrap ErrRewriteRefused, so
// a caller does not record the table as one that cannot be staged.
func TestPlanRewrite_couldNotLookIsNotARefusal_3681(t *testing.T) {
	dir := t.TempDir()
	garbage := filepath.Join(dir, "garbage.parquet")
	if err := os.WriteFile(garbage, []byte("not a parquet file"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(dir, "missing.parquet"), garbage} {
		_, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: path, PKCols: pkColsIntID()})
		if err == nil || errors.Is(err, ErrRewriteRefused) {
			t.Errorf("%s: err = %v, want an error that is not a refusal", filepath.Base(path), err)
		}
	}
}

// A capture gap is not the plan's to judge. It belongs to the refresh's own
// window: a refresh that meets one rewrites the table instead of writing a
// pair (chainHardReason with the gap says why), so no pair is ever written
// across a known gap, and every chain a plan reads holds only windows that
// were read whole. The plan takes no gap and stages such a chain; the
// refresh that adopts B' (step 3) checks the gap of its own window, as it
// does for every window.
func TestPlanRewrite_captureGapIsTheRefreshs_3681(t *testing.T) {
	noCompaction(t)
	root := t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	plan := mustPlan(t, base, t0)
	at := t0.Add(time.Hour)
	if why := chainHardReason(plan.delta, &CaptureGap{}, at, true, "", time.Time{}, time.Time{}); why != "the run proceeded over a known capture gap" {
		t.Errorf("the refresh's reason over a gap = %q", why)
	}
	if why := chainHardReason(plan.delta, nil, at, true, "", time.Time{}, time.Time{}); why != "" {
		t.Errorf("the plan's own reason = %q", why)
	}
}

// requireKeyIndexRoom fails, with the true cause, a test that needs a key
// index built where the disk has too little room for keyidx to try: keyidx
// skips the build then, by design, and the test would fail for a reason it
// does not name.
func requireKeyIndexRoom(t *testing.T, dir string) {
	t.Helper()
	need := uint64(keyidx.FreeMargin) + 64<<20
	for _, d := range []string{dir, duckdbutil.ScratchDir()} {
		free, _, err := doctor.DiskSpace(d)
		if err != nil {
			t.Fatalf("free space of %s: %v", d, err)
		}
		if free < need {
			t.Fatalf("%s needs at least %d bytes free for the key index (keyidx keeps %d free and skips the build otherwise); it has %d. Set TMPDIR to a filesystem with room.",
				d, need, int64(keyidx.FreeMargin), free)
		}
	}
}

package reconstruct

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/status"
)

// Tests of the refresh taking a staged rewrite (#3681, step 3). A small
// model stands in for the index: every change is an event at a binlog
// position, and a refresh folds the events after the anchor resumeTable
// hands it, up to its cut, the way the fetch in ReconstructTable does. Each
// published table is compared with one rewrite of the original base over
// every event up to the same cut: a refresh that resumes from the wrong
// place, or over the wrong file, publishes another table.

const adoptBinlog = "binlog.000009"

type adoptEvent struct {
	pos uint64
	row *query.ResultRow
}

type adoptRig struct {
	t              *testing.T
	root, stages   string
	t0             time.Time
	base0          string
	events         []adoptEvent
	compactDir     string
	overridden     bool
	allowGaps      bool
	floor          time.Time
	beforePublish  func(snapDir string)
	// config changes each refresh's FullTableConfig before it runs.
	config         func(*FullTableConfig)
	lastResume     tableResume
	lastSnapDir    string
	lastPublishErr error
}

func newAdoptRig(t *testing.T) *adoptRig {
	t.Helper()
	noCompaction(t)
	r := &adoptRig{t: t, root: t.TempDir(), stages: t.TempDir(), t0: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)}
	r.base0 = writeStampedBaseline(t, r.root, r.t0)
	return r
}

func (r *adoptRig) min(n int) time.Time { return r.t0.Add(time.Duration(n) * time.Minute) }

func (r *adoptRig) add(pos uint64, row *query.ResultRow) {
	r.events = append(r.events, adoptEvent{pos: pos, row: row})
}

// after says an event at pos is past anchor: the base's anchor is in an
// earlier binlog file than every event.
func adoptAfter(anchor baseline.DumpMetadata, pos uint64) bool {
	switch {
	case anchor.BinlogFile < adoptBinlog:
		return true
	case anchor.BinlogFile > adoptBinlog:
		return false
	}
	return pos > uint64(anchor.BinlogPos)
}

// window is the fold of the events after anchor up to cut: the last event
// per key, as the fold keeps it. Fresh rows each time, as a fetch returns
// them: the writers add their own columns to the rows they are given.
func (r *adoptRig) window(anchor baseline.DumpMetadata, cut uint64) map[string]*query.ResultRow {
	m := map[string]*query.ResultRow{}
	for _, e := range r.events {
		if adoptAfter(anchor, e.pos) && e.pos <= cut {
			row := *e.row
			row.RowBefore, row.RowAfter = maps.Clone(e.row.RowBefore), maps.Clone(e.row.RowAfter)
			m[e.row.PKValues] = &row
		}
	}
	return m
}

// refresh does what ReconstructTable does around the publish of one table
// with deltas on: find the newest snapshot, resume (resumeTable, the code
// under test), fold the window from the anchor it returns, publish.
func (r *adoptRig) refresh(at time.Time, cut uint64, staged bool) (string, *TableReport, error) {
	t := r.t
	t.Helper()
	ctx := context.Background()
	path, snapTime, _, err := FindBaseline(ctx, r.root, "mydb", "orders", at)
	if err != nil {
		t.Fatalf("FindBaseline(%s): %v", at, err)
	}
	bmeta, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatal(err)
	}
	snapDir := filepath.Join(r.root, SnapshotDirName(at))
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := FullTableConfig{At: at, OutputFormat: OutputFormatParquet, TableDeltas: true, snapshotDir: snapDir,
		CompactDir: r.compactDir, ChainStartFloor: r.floor, AllowGaps: r.allowGaps}
	if cut > 0 {
		// Zero: an index that held no change, so the run has no cut.
		cfg.cut = &query.BinlogPos{File: adoptBinlog, Pos: cut}
	}
	if staged {
		cfg.StagedRoot = r.stages
	}
	if r.config != nil {
		r.config(&cfg)
	}
	res, err := resumeTable(ctx, cfg, "mydb", "orders", r.overridden, path, snapTime, bmeta)
	if err != nil {
		return "", nil, err
	}
	r.lastResume, r.lastSnapDir = res, snapDir
	if r.beforePublish != nil {
		r.beforePublish(snapDir)
	}
	rep := newTableReport("mydb", "orders")
	err = publishWithTableDelta(ctx, tableDeltaPublish{
		cfg: cfg, schema: "mydb", table: "orders",
		basePath: res.basePath, chainStart: res.snapshotTime, baseMeta: res.bmeta, anchorMeta: res.anchorMeta,
		prev: res.prev, fold: foldOf(r.window(res.anchorMeta, cut)), pkCols: pkColsIntID(), streamCaptured: true,
		stagedAdopted: res.staged,
	}, rep)
	// What ReconstructTable does with a failure after an adoption.
	err = failedAdoption(ctx, err, res, "mydb", "orders")
	r.lastPublishErr = err
	if err != nil {
		// The run's snapshot is not published.
		if rerr := os.RemoveAll(snapDir); rerr != nil {
			t.Fatal(rerr)
		}
		return "", rep, err
	}
	return filepath.Join(snapDir, "mydb", "orders.parquet"), rep, nil
}

func (r *adoptRig) mustRefresh(at time.Time, cut uint64, staged bool) (string, *TableReport) {
	r.t.Helper()
	nb, rep, err := r.refresh(at, cut, staged)
	if err != nil {
		r.t.Fatalf("refresh at %s: %v", at, err)
	}
	return nb, rep
}

// model is the table after every event up to cut, as one rewrite of the
// original base writes it.
func (r *adoptRig) model(cut uint64, at time.Time) []string {
	r.t.Helper()
	all := baseline.DumpMetadata{BinlogFile: "binlog.000001"}
	_, file, _ := emitSnapshot(r.t, r.base0, r.window(all, cut), &query.BinlogPos{File: adoptBinlog, Pos: cut}, at)
	return normRows(r.t, file, nil)
}

// checkModel requires the table published at base (with its chain) to be
// the model at cut.
func (r *adoptRig) checkModel(base string, cut uint64, at time.Time, when string) {
	r.t.Helper()
	got := normRows(r.t, materializedState(r.t, base), nil)
	if want := r.model(cut, at); !slices.Equal(got, want) {
		r.t.Fatalf("%s: the table is not the model at %d:\n%s", when, cut, diffRows(got, want))
	}
}

// stage stages the chain of the snapshot written at snapAt.
func (r *adoptRig) stage(snapAt time.Time) string {
	r.t.Helper()
	requireKeyIndexRoom(r.t, r.stages)
	base := filepath.Join(r.root, SnapshotDirName(snapAt), "mydb", "orders.parquet")
	dir, _, err := planAndStage(r.t, base, pkColsIntID(), snapAt, r.stages)
	if err != nil {
		r.t.Fatalf("stage: %v", err)
	}
	return dir
}

// adoptFixture: a base at t0, pairs 0, 1 and 2 at t0+1m, +2m and +3m (cuts
// 100, 200, 300), a stage at pair 1, and events after pair 2 for the next
// refresh, at t0+4m with cut 400.
func adoptFixture(t *testing.T) (*adoptRig, string) {
	t.Helper()
	r := newAdoptRig(t)
	r.add(50, ins(9, "nine"))
	r.add(60, upd(1, "one-v2"))
	r.mustRefresh(r.min(1), 100, false)
	r.add(150, upd(9, "nine-v2"))
	r.add(160, del(2))
	r.add(170, ins(10, "ten"))
	r.mustRefresh(r.min(2), 200, false)
	stage := r.stage(r.min(2))
	r.add(250, upd(10, "ten-v2"))
	r.add(260, ins(11, "eleven"))
	r.add(270, del(9))
	r.mustRefresh(r.min(3), 300, false)
	r.add(350, upd(1, "one-v3"))
	r.add(360, ins(2, "two-again"))
	return r, stage
}

func stagedFile(dir string) string { return filepath.Join(dir, "mydb", "orders.parquet") }

func mustExist(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Stat(path)
	if got := err == nil; got != want {
		t.Fatalf("%s exists = %v, want %v (err %v)", path, got, want, err)
	}
}

// logHas reports whether a captured log line at level holds every part.
func logHas(buf *bytes.Buffer, level string, parts ...string) bool {
	for _, line := range strings.Split(buf.String(), "\n") {
		if !strings.Contains(line, "level="+level) {
			continue
		}
		ok := true
		for _, p := range parts {
			ok = ok && strings.Contains(line, p)
		}
		if ok {
			return true
		}
	}
	return false
}

// The refresh takes the stage: B' carried in (linked, with its key index),
// pair 0 of a new chain over it holds the window from pair 1's cut, the table
// is the model, and the stage stays until the next refresh.
func TestAdoptStagedBase_happyPath_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	s := readStaged(t, stage)
	buf := captureLogs(t)
	nb, rep := r.mustRefresh(r.min(4), 400, true)

	// The five together, as resumeTable hands them to the rest of the run.
	res := r.lastResume
	bPath := stagedFile(stage)
	if res.staged != stage || res.basePath != bPath || res.prev != nil ||
		!res.snapshotTime.Equal(r.min(2)) || !res.bmeta.SnapshotTimestamp.Equal(r.min(2)) ||
		!res.fetchSince.Equal(r.min(2)) || res.anchorMeta.BinlogFile != adoptBinlog || res.anchorMeta.BinlogPos != 200 {
		t.Fatalf("resume = base %s time %s prev %v since %s anchor %s:%d staged %q; want B' at pair 1's time and anchor",
			res.basePath, res.snapshotTime, res.prev != nil, res.fetchSince, res.anchorMeta.BinlogFile, res.anchorMeta.BinlogPos, res.staged)
	}
	if rep.DeltaStagedAdopted != stage || !rep.TableDelta || !rep.DeltaPairWritten || rep.DeltaSeq != 0 || rep.DeltaCompacted != "" {
		t.Fatalf("report = %+v, want pair 0 over the adopted stage", rep)
	}
	if !rep.ArithmeticChecked || len(rep.ArithmeticProblems) != 0 {
		t.Fatalf("the refresh's arithmetic did not close over the adopted base: %v", rep.ArithmeticProblems)
	}
	r.checkModel(nb, 400, r.min(4), "after the adoption")

	// B' is the new snapshot's base, linked, with its key index.
	a, _ := os.Stat(bPath)
	b, _ := os.Stat(nb)
	if !os.SameFile(a, b) {
		t.Fatalf("the published base is not the stage's file")
	}
	if s.KeyIndex != "written" {
		t.Fatalf("fixture: the stage wrote no key index (%q)", s.KeyIndex)
	}
	if bound, err := keyidx.Bound(nb); err != nil || !bound {
		t.Fatalf("the key index of B' did not travel with it: %v %v", bound, err)
	}
	// Pair 0's footer: stamped at this refresh (never at B''s time), a chain
	// that starts at pair 1's time, over B''s anchor and size, and the CREATE
	// TABLE read as of the original base, not as of the stage.
	_, ups := baseline.TableDeltaPaths(nb, 0)
	pm, err := baseline.ReadParquetMetadata(ups)
	if err != nil {
		t.Fatal(err)
	}
	if !pm.SnapshotTimestamp.Equal(r.min(4)) || !pm.DeltaChainStart.Equal(r.min(2)) ||
		pm.DeltaBaseAnchor != adoptBinlog+":200" || pm.DeltaBaseSize != s.Size || pm.BinlogPos != 400 {
		t.Fatalf("pair 0 footer: time %s chain %s base %s/%d pos %d", pm.SnapshotTimestamp, pm.DeltaChainStart, pm.DeltaBaseAnchor, pm.DeltaBaseSize, pm.BinlogPos)
	}
	if !pm.CreateTableAsOf.Equal(r.t0) {
		t.Fatalf("pair 0 records the CREATE TABLE as of %s, want the original base's %s", pm.CreateTableAsOf, r.t0)
	}
	if _, since, _, err := FindBaseline(context.Background(), r.root, "mydb", "orders", r.min(4)); err != nil || !since.Equal(r.min(2)) {
		t.Fatalf("FindBaseline after the adoption: %s %v; want the new chain's start %s", since, err, r.min(2))
	}
	mustExist(t, stage, true)
	if strings.Contains(buf.String(), "had none") {
		t.Fatalf("the adoption said the table had no chain:\n%s", buf)
	}
	if !logHas(buf, "INFO", "staged rewrite adopted", stage) {
		t.Fatalf("no adoption line:\n%s", buf)
	}
	if logHas(buf, "WARN") {
		t.Fatalf("a warning on the adopting refresh:\n%s", buf)
	}
}

// After the adoption, window after window: the table is the model at every
// cut, the stage goes at the next refresh at Info (it was taken), and the
// chain over B' grows.
func TestAdoptStagedBase_windowsAfterAdoption_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	r.mustRefresh(r.min(4), 400, true)
	buf := captureLogs(t)
	steps := [][]*query.ResultRow{
		{upd(11, "eleven-v2"), del(1)},
		{},
		{ins(1, "one-back"), ins(12, "twelve"), del(10)},
		{upd(12, "twelve-v2"), upd(2, "two-v2"), del(3)},
		{ins(3, "three-back")},
	}
	// The chain over B' starts at pair 0, written at min 4 with cut 400. An
	// empty window over a chain writes no pair: the next one resumes from
	// the last pair written.
	lastSeq, lastCut := 0, uint64(400)
	for i, evs := range steps {
		cut := uint64(500 + 100*i)
		for j, e := range evs {
			r.add(cut-50+uint64(j), e)
		}
		at := r.min(5 + i)
		nb, rep := r.mustRefresh(at, cut, true)
		if rep.DeltaStagedAdopted != "" {
			t.Fatalf("window %d adopted %s again", i, rep.DeltaStagedAdopted)
		}
		r.checkModel(nb, cut, at, fmt.Sprintf("window %d", i))
		if got := r.lastResume.anchorMeta; got.BinlogFile != adoptBinlog || uint64(got.BinlogPos) != lastCut {
			t.Fatalf("window %d resumed from %s:%d, want the last pair's cut %d", i, got.BinlogFile, got.BinlogPos, lastCut)
		}
		if rep.DeltaCompacted != "" {
			t.Fatalf("window %d rewrote the table: %s", i, rep.DeltaCompacted)
		}
		if len(evs) > 0 {
			lastSeq, lastCut = lastSeq+1, cut
			if !rep.DeltaPairWritten || rep.DeltaSeq != lastSeq {
				t.Fatalf("window %d: pair written %v seq %d, want pair %d", i, rep.DeltaPairWritten, rep.DeltaSeq, lastSeq)
			}
			if !rep.ArithmeticChecked || len(rep.ArithmeticProblems) != 0 {
				t.Fatalf("window %d: arithmetic checked %v, problems %v", i, rep.ArithmeticChecked, rep.ArithmeticProblems)
			}
		} else if rep.DeltaPairWritten {
			t.Fatalf("window %d is empty and wrote pair %d", i, rep.DeltaSeq)
		}
		if _, since, _, err := FindBaseline(context.Background(), r.root, "mydb", "orders", at); err != nil || !since.Equal(r.min(2)) {
			t.Fatalf("window %d: the chain starts at %s (%v), want pair 1's time %s", i, since, err, r.min(2))
		}
		if i == 0 {
			mustExist(t, stage, false)
			if !logHas(buf, "INFO", "staged rewrite removed", "it was adopted") {
				t.Fatalf("the stage taken was not removed at Info:\n%s", buf)
			}
			if logHas(buf, "WARN") {
				t.Fatalf("a warning after the adoption:\n%s", buf)
			}
		}
	}
}

// Every check that refuses a stage: the stage is removed with a Warn that
// says why, and the table is published as without it (pair 3 of the same
// chain), and is the model.
func TestAdoptStagedBase_refusals_3681(t *testing.T) {
	edit := func(f func(*StagedRewrite)) func(*testing.T, *adoptRig, string) {
		return func(t *testing.T, _ *adoptRig, dir string) {
			s := readStaged(t, dir)
			f(&s)
			writeSidecar(t, dir, s)
		}
	}
	for _, c := range []struct {
		name   string
		damage func(*testing.T, *adoptRig, string)
		reason string
	}{
		{"no _SUCCESS", func(t *testing.T, _ *adoptRig, dir string) {
			if err := os.Remove(filepath.Join(dir, baseline.SuccessMarker)); err != nil {
				t.Fatal(err)
			}
		}, "it is not finished"},
		{"sidecar unreadable", func(t *testing.T, _ *adoptRig, dir string) {
			if err := os.WriteFile(filepath.Join(dir, StagedMarkerFile), []byte("{not json"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "its sidecar cannot be read"},
		{"sidecar missing", func(t *testing.T, _ *adoptRig, dir string) {
			if err := os.Remove(filepath.Join(dir, StagedMarkerFile)); err != nil {
				t.Fatal(err)
			}
		}, "its sidecar cannot be read"},
		{"file missing", func(t *testing.T, _ *adoptRig, dir string) {
			if err := os.Remove(stagedFile(dir)); err != nil {
				t.Fatal(err)
			}
		}, "its file is not there"},
		{"sidecar of another table", edit(func(s *StagedRewrite) { s.Table = "Orders" }), "its sidecar names table mydb.Orders"},
		{"sidecar names another file", edit(func(s *StagedRewrite) { s.File = filepath.Join("mydb", "other.parquet") }), "its sidecar names file"},
		{"size", edit(func(s *StagedRewrite) { s.Size++ }), "and its sidecar says"},
		{"crc", edit(func(s *StagedRewrite) { s.CRC32C = "00000000" }), "CRC-32C is"},
		{"footer", edit(func(s *StagedRewrite) { s.EventMark = "another-mark" }), "event mark"},
		{"chain start in the sidecar", edit(func(s *StagedRewrite) { s.ChainStart = s.ChainStart.Add(time.Second) }), "its sidecar names chain"},
		{"base anchor", edit(func(s *StagedRewrite) { s.BaseAnchor = "binlog.000007:5" }), "folded from another base"},
		{"base size", edit(func(s *StagedRewrite) { s.BaseSize++ }), "folded from another base"},
		{"pair anchor", edit(func(s *StagedRewrite) { s.BinlogPos = 199 }), "the chain's pair 1 records"},
		{"chain start in the name", func(t *testing.T, r *adoptRig, dir string) {
			other := filepath.Join(filepath.Dir(dir), stageDirName(r.t0.Add(-time.Hour), 1))
			if err := os.Rename(dir, other); err != nil {
				t.Fatal(err)
			}
		}, "it is of another chain"},
		{"pair past the chain", func(t *testing.T, r *adoptRig, dir string) {
			other := filepath.Join(filepath.Dir(dir), stageDirName(r.t0, 5))
			if err := os.Rename(dir, other); err != nil {
				t.Fatal(err)
			}
		}, "it names pair 5, and the table's chain ends at pair 2"},
		{"lag", func(t *testing.T, _ *adoptRig, _ string) {
			prev := rewriteMaxLag
			rewriteMaxLag = time.Minute
			t.Cleanup(func() { rewriteMaxLag = prev })
		}, "at most 1m0s before it is taken"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, stage := adoptFixture(t)
			c.damage(t, r, stage)
			buf := captureLogs(t)
			nb, rep := r.mustRefresh(r.min(4), 400, true)
			if rep.DeltaStagedAdopted != "" || r.lastResume.staged != "" {
				t.Fatalf("adopted %s", rep.DeltaStagedAdopted)
			}
			if rep.DeltaSeq != 3 || !rep.DeltaPairWritten || rep.DeltaCompacted != "" {
				t.Fatalf("report = %+v, want pair 3 of the same chain", rep)
			}
			r.checkModel(nb, 400, r.min(4), "after the refusal")
			if es := dirEntries(t, filepath.Dir(stage)); len(es) != 0 {
				t.Fatalf("the staging directory still holds %v", es)
			}
			if !logHas(buf, "WARN", "staged rewrite removed, not adopted", c.reason) {
				t.Fatalf("no Warn naming %q:\n%s", c.reason, buf)
			}
		})
	}
}

// Where a stage is not looked for at all, it is left alone and nothing is
// said: no staging root, a run that accepts gaps, a table read again alone, a
// PostgreSQL footer.
func TestAdoptStagedBase_notLookedFor_3681(t *testing.T) {
	for _, c := range []struct {
		name string
		run  func(*testing.T, *adoptRig) tableResume
	}{
		{"no staging root", func(t *testing.T, r *adoptRig) tableResume {
			r.mustRefresh(r.min(4), 400, false)
			return r.lastResume
		}},
		{"gaps allowed", func(t *testing.T, r *adoptRig) tableResume {
			r.allowGaps = true
			r.mustRefresh(r.min(4), 400, true)
			return r.lastResume
		}},
		{"overridden", func(t *testing.T, r *adoptRig) tableResume {
			r.overridden = true
			r.mustRefresh(r.min(4), 400, true)
			return r.lastResume
		}},
		{"postgres footer", func(t *testing.T, r *adoptRig) tableResume {
			path, at, _, err := FindBaseline(context.Background(), r.root, "mydb", "orders", r.min(4))
			if err != nil {
				t.Fatal(err)
			}
			bmeta, err := baseline.ReadParquetMetadata(path)
			if err != nil {
				t.Fatal(err)
			}
			bmeta.LSN = 42
			cfg := FullTableConfig{At: r.min(4), OutputFormat: OutputFormatParquet, TableDeltas: true, StagedRoot: r.stages}
			res, err := resumeTable(context.Background(), cfg, "mydb", "orders", false, path, at, bmeta)
			if err != nil {
				t.Fatal(err)
			}
			return res
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, stage := adoptFixture(t)
			buf := captureLogs(t)
			res := c.run(t, r)
			if res.staged != "" || res.prev == nil || res.anchorMeta.BinlogPos != 300 {
				t.Fatalf("resume = staged %q prev %v anchor %d; want the chain's newest pair", res.staged, res.prev != nil, res.anchorMeta.BinlogPos)
			}
			mustExist(t, stagedFile(stage), true)
			if strings.Contains(buf.String(), "staged rewrite") {
				t.Fatalf("a stage that was not looked for was spoken of:\n%s", buf)
			}
		})
	}
}

// Pair N folded into a range pair by a minor compaction after it was staged:
// still the chain's state at N, so still adopted.
func TestAdoptStagedBase_rangePair_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	r.compactDir = t.TempDir()
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	chain, err := baseline.ListTableDelta(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	dir := CompactionDir(r.compactDir, "mydb", "orders", r.t0)
	if _, err := CompactTableDeltaMinor(context.Background(), base, chain, 0, 2, dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, baseline.SuccessMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// The compaction is taken by a refresh that does not look for stages.
	_, rep := r.mustRefresh(r.min(4), 400, false)
	if rep.DeltaCompactedRange != "0-2" {
		t.Fatalf("fixture: compaction not adopted: %+v", rep)
	}
	r.add(450, upd(11, "eleven-v2"))
	nb, rep := r.mustRefresh(r.min(5), 500, true)
	if rep.DeltaStagedAdopted != stage || rep.DeltaSeq != 0 {
		t.Fatalf("report = %+v, want the stage at pair 1 (inside range 0-2) adopted", rep)
	}
	r.checkModel(nb, 500, r.min(5), "after the adoption over a range pair")
}

// A rewrite in the refresh between the stage and the next refresh starts a
// new chain: the stage is of the old one and is removed.
func TestAdoptStagedBase_inlineRewriteInBetween_3681(t *testing.T) {
	r := newAdoptRig(t)
	r.add(50, ins(9, "nine"))
	r.mustRefresh(r.min(1), 100, false)
	r.add(150, del(2))
	r.mustRefresh(r.min(2), 200, false)
	stage := r.stage(r.min(2))
	r.add(250, upd(9, "nine-v2"))
	// The chain started at t0, at the floor: this refresh writes the table in full.
	r.floor = r.t0
	_, rep := r.mustRefresh(r.min(3), 300, false)
	if rep.DeltaCompacted == "" || rep.DeltaStagedAdopted != "" {
		t.Fatalf("fixture: report = %+v, want a rewrite in the refresh without the stage", rep)
	}
	r.floor = time.Time{}
	r.add(350, ins(12, "twelve"))
	buf := captureLogs(t)
	nb, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != "" {
		t.Fatalf("a stage of an ended chain was adopted")
	}
	r.checkModel(nb, 400, r.min(4), "after the rewrite in between")
	mustExist(t, stage, false)
	if !logHas(buf, "WARN", "the chain it was built for was ended while the stage was built") {
		t.Fatalf("no Warn for the stage of an ended chain:\n%s", buf)
	}
}

// A rule that ends chains still runs after an adoption: here the floor is
// past pair 1's time, where the chain an adoption starts would begin, so the
// table is written in full in the refresh, from B' and the window after it.
// The refresh after that removes the stage at Info: the base it reads was
// folded from B'.
func TestAdoptStagedBase_hardReasonAfterAdoption_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	r.floor = r.min(3) // after B''s time (pair 1, min 2): the new chain would start at or before it
	buf0 := captureLogs(t)
	nb, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != stage || rep.DeltaCompacted == "" || !strings.Contains(rep.DeltaCompacted, "too close to the oldest events") {
		t.Fatalf("report = %+v, want the stage adopted and the table then written in full", rep)
	}
	r.checkModel(nb, 400, r.min(4), "after the rewrite from B'")
	if !logHas(buf0, "INFO", "staged rewrite adopted", stage, "rewritten=true") {
		t.Fatalf("no adoption line for the table written in full from B':\n%s", buf0)
	}
	r.floor = time.Time{}
	buf := captureLogs(t)
	r.add(450, del(11))
	nb, _ = r.mustRefresh(r.min(5), 500, true)
	r.checkModel(nb, 500, r.min(5), "the refresh after")
	mustExist(t, stage, false)
	if !logHas(buf, "INFO", "it was adopted") || logHas(buf, "WARN") {
		t.Fatalf("the stage a rewrite was folded from was not removed at Info:\n%s", buf)
	}
}

// The adopting refresh fails after B' is carried into its snapshot, and
// returns: the error names the stage and both starts of the window, the
// stage is removed with a Warn naming the error, and the next refresh folds
// the table as it would without the stage (pair 3 of the same chain).
func TestAdoptStagedBase_failedAdoptionRemovesTheStage_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	r.beforePublish = func(snapDir string) {
		// A directory where pair 0's upserts file goes: the pair cannot be
		// written, after the base is carried.
		_, ups := baseline.TableDeltaPaths(filepath.Join(snapDir, "mydb", "orders.parquet"), 0)
		if err := os.MkdirAll(ups, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	buf := captureLogs(t)
	_, frep, err := r.refresh(r.min(4), 400, true)
	if err == nil {
		t.Fatal("fixture: the adopting refresh did not fail")
	}
	if frep.DeltaStagedAdopted != "" || logHas(buf, "INFO", "staged rewrite adopted") {
		t.Fatalf("a failed refresh said it adopted the stage (report %q):\n%s", frep.DeltaStagedAdopted, buf)
	}
	if r.lastResume.staged != stage {
		t.Fatalf("fixture: the failed refresh had not adopted the stage")
	}
	for _, want := range []string{stage, "read the changes from " + r.min(2).Format(time.RFC3339),
		"reads them from " + r.min(3).Format(time.RFC3339), "the stage is removed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q: %v", want, err)
		}
	}
	// Typed, so a job that stages rewrites knows not to stage this chain at
	// this pair again.
	// The chain and pair, read from the footer of the newest pair of the
	// snapshot the stage was made from, not from the stage's name.
	chain, cerr := baseline.ListTableDelta(context.Background(), filepath.Join(r.root, SnapshotDirName(r.min(2)), "mydb", "orders.parquet"))
	if cerr != nil || chain == nil || len(chain.Files) == 0 {
		t.Fatalf("fixture: the stage's chain: %v", cerr)
	}
	pairN, ferr := baseline.ReadParquetMetadata(chain.Last().Upserts)
	if ferr != nil || pairN.DeltaChainStart.IsZero() {
		t.Fatalf("fixture: pair N's footer: %v", ferr)
	}
	var ae *StagedAdoptionError
	if !errors.As(err, &ae) || ae.Schema != "mydb" || ae.Table != "orders" || !ae.ChainStart.Equal(pairN.DeltaChainStart) || ae.Seq != pairN.DeltaSeq {
		t.Errorf("the failure is %#v, want a StagedAdoptionError of mydb.orders at %s pair %d", ae, pairN.DeltaChainStart, pairN.DeltaSeq)
	}
	mustExist(t, stage, false)
	if !logHas(buf, "WARN", "the refresh that adopted it failed", stage) {
		t.Fatalf("no Warn naming the failure:\n%s", buf)
	}
	r.beforePublish = nil
	r.add(450, ins(13, "thirteen"))
	nb, rep := r.mustRefresh(r.min(5), 500, true)
	if rep.DeltaStagedAdopted != "" || rep.DeltaSeq != 3 {
		t.Fatalf("report = %+v, want pair 3 of the same chain, as without the stage", rep)
	}
	r.checkModel(nb, 500, r.min(5), "the refresh after the failure")
}

// The process ends after B' is carried into the adopting refresh's snapshot
// and before it is published, so no error path runs: the snapshot is left
// incomplete, the stage stays, and the next refresh takes it.
func TestAdoptStagedBase_crashBetweenCarryAndPublish_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	ctx := context.Background()
	at := r.min(4)
	path, snapTime, _, err := FindBaseline(ctx, r.root, "mydb", "orders", at)
	if err != nil {
		t.Fatal(err)
	}
	bmeta, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatal(err)
	}
	snapDir := filepath.Join(r.root, SnapshotDirName(at))
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteIncompleteMarker(snapDir); err != nil {
		t.Fatal(err)
	}
	cfg := FullTableConfig{At: at, OutputFormat: OutputFormatParquet, TableDeltas: true, snapshotDir: snapDir, StagedRoot: r.stages}
	res, err := resumeTable(ctx, cfg, "mydb", "orders", false, path, snapTime, bmeta)
	if err != nil || res.staged != stage {
		t.Fatalf("fixture: resume adopted %q: %v", res.staged, err)
	}
	if _, err := carryForward(ctx, res.basePath, snapDir, "mydb", "orders"); err != nil {
		t.Fatal(err)
	}
	// The process ends here.
	mustExist(t, stagedFile(stage), true)
	r.add(450, ins(13, "thirteen"))
	nb, rep := r.mustRefresh(r.min(5), 500, true)
	if rep.DeltaStagedAdopted != stage || rep.DeltaSeq != 0 {
		t.Fatalf("report = %+v, want the stage adopted by the refresh after the crash", rep)
	}
	r.checkModel(nb, 500, r.min(5), "after the adoption retried")
}

// A run that was stopped is no finding on the stage: kept, and said so,
// whether the error says it (canceled, past its deadline) or only the
// context does (a driver failing on a connection closed under it).
func TestFailedAdoption_stoppedKeepsTheStage_3681(t *testing.T) {
	dir := t.TempDir()
	res := tableResume{staged: dir}
	bg := context.Background()
	for _, stop := range []error{context.Canceled, context.DeadlineExceeded} {
		err := failedAdoption(bg, fmt.Errorf("fold: %w", stop), res, "mydb", "orders")
		if !errors.Is(err, stop) || !strings.Contains(err.Error(), "which is kept: the run was stopped") {
			t.Fatalf("%v: %v", stop, err)
		}
		mustExist(t, dir, true)
	}
	stopped, cancel := context.WithCancel(bg)
	cancel()
	driver := errors.New("invalid connection")
	if err := failedAdoption(stopped, driver, res, "mydb", "orders"); !errors.Is(err, driver) || !strings.Contains(err.Error(), "which is kept: the run was stopped") {
		t.Fatalf("a plain error from a stopped run: %v", err)
	}
	mustExist(t, dir, true)
	if err := failedAdoption(bg, nil, res, "mydb", "orders"); err != nil {
		t.Fatalf("no error: %v", err)
	}
	plain := errors.New("x")
	if err := failedAdoption(bg, plain, tableResume{}, "mydb", "orders"); err != plain {
		t.Fatalf("no stage: the error changed to %v", err)
	}
	mustExist(t, dir, true)
	gap := &query.GapError{}
	if err := failedAdoption(bg, fmt.Errorf("fetch: %w", gap), res, "mydb", "orders"); !errors.As(err, &gap) {
		t.Fatalf("the wrapped error lost its type: %v", err)
	}
	mustExist(t, dir, false)
}

// Two stages of the chain: the later pair is taken, the earlier one removed
// at Info. A stage at the chain's newest pair is taken too.
func TestAdoptStagedBase_latestOfTwo_3681(t *testing.T) {
	r, stage1 := adoptFixture(t)
	stage2 := r.stage(r.min(3))
	buf := captureLogs(t)
	nb, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != stage2 || r.lastResume.anchorMeta.BinlogPos != 300 {
		t.Fatalf("adopted %q from %d, want %s", rep.DeltaStagedAdopted, r.lastResume.anchorMeta.BinlogPos, stage2)
	}
	r.checkModel(nb, 400, r.min(4), "after taking the later stage")
	mustExist(t, stage1, false)
	mustExist(t, stage2, true)
	if !logHas(buf, "INFO", "a stage of the same chain at pair 2 is taken instead") || logHas(buf, "WARN") {
		t.Fatalf("the earlier stage was not removed at Info:\n%s", buf)
	}
}

// Names in the table's staging directory that are not a stage's are never
// touched: the working directory of a stage being built lives there.
func TestAdoptStagedBase_leavesOtherNames_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	parent := filepath.Dir(stage)
	others := []string{
		"bintrail-compact-v2-host-123",
		SnapshotDirName(r.t0) + "-1",
		SnapshotDirName(r.t0) + "-0000001",
		strings.ReplaceAll(SnapshotDirName(r.t0), "-", ":") + "-000001",
	}
	for _, o := range others {
		if err := os.MkdirAll(filepath.Join(parent, o), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(parent, "stray-file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != stage {
		t.Fatalf("report = %+v", rep)
	}
	for _, o := range append(others, "stray-file") {
		mustExist(t, filepath.Join(parent, o), true)
	}
}

// The name a refresh adopts is the name StageDir gives: UTC, the snapshot
// directory's time format, six digits.
func TestStageDirName_isStageDirs_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	plan := mustPlan(t, base, r.t0)
	if got, want := StageDir(r.stages, plan), filepath.Join(r.stages, "mydb", "orders", stageDirName(plan.ChainStart(), plan.Seq())); got != want {
		t.Fatalf("StageDir = %s, stageDirName gives %s", got, want)
	}
	if filepath.Base(stage) != "2026-05-01T12-00-00Z-000001" {
		t.Fatalf("stage name = %s", filepath.Base(stage))
	}
	bogota := time.FixedZone("UTC-5", -5*3600)
	at := time.Date(2026, 5, 1, 7, 0, 0, 0, bogota)
	for _, c := range []struct {
		seq  int
		want string
	}{{0, "2026-05-01T12-00-00Z-000000"}, {7, "2026-05-01T12-00-00Z-000007"}, {999999, "2026-05-01T12-00-00Z-999999"}} {
		if got := stageDirName(at, c.seq); got != c.want {
			t.Errorf("stageDirName(%s, %d) = %s, want %s", at, c.seq, got, c.want)
		}
		start, seq, ok := parseStageDirName(c.want)
		if !ok || !start.Equal(at) || seq != c.seq {
			t.Errorf("parseStageDirName(%s) = %s %d %v", c.want, start, seq, ok)
		}
	}
	for _, bad := range []string{"", "-000001", "2026-05-01T12-00-00Z", "2026-05-01T12-00-00Z-00001", "2026-05-01T12-00-00Z-0000001",
		"2026-05-01T12-00-00Z-00000a", "2026-05-01T12:00:00Z-000001", "2026-05-01T07-00-00-05-00-000001", "bintrail-compact-v2-x-000001"} {
		if _, _, ok := parseStageDirName(bad); ok {
			t.Errorf("parseStageDirName(%q) took it as a stage", bad)
		}
	}
}

// The chain an adoption starts begins at pair N's time, at most rewriteMaxLag
// before the refresh. For the lines the daemon draws (status.RefreshRule.Line)
// over the retention the rotation panel calls comfortable with deltas on
// (consoleapp.minRetainForTableDeltas: an interval, an hour and an interval,
// plus an hour) and longer ones, that start is after the line: an adopted B'
// is not written in full again at once for its start. At the bare minimum
// retention the line sits about one interval before the refresh, so it ends
// any chain older than that, an adopted one included: the table is then
// written in full from B' (TestAdoptStagedBase_hardReasonAfterAdoption_3681),
// correct and with nothing saved.
func TestRewriteMaxLag_belowTheChainFloor_3681(t *testing.T) {
	at := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	for _, interval := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute} {
		comfortable := interval + status.CycleMargin(interval) + time.Hour
		for _, retain := range []time.Duration{comfortable, 24 * time.Hour, 7 * 24 * time.Hour} {
			rule := status.RefreshRule{Retain: retain, Interval: interval, DropsAfter: retain}
			line, ok := rule.Line(at.Add(-retain), at)
			if !ok {
				t.Fatalf("interval %s retain %s: no line", interval, retain)
			}
			if why := chainHardReason(nil, nil, at, true, "", line, at.Add(-rewriteMaxLag)); why != "" {
				t.Errorf("interval %s retain %s (line %s): an adopted base at the most lag is ended at once: %s", interval, retain, line, why)
			}
		}
	}
	if rewriteMaxLag >= tableDeltaMaxAge {
		t.Errorf("rewriteMaxLag %s is not below the chain age rule %s", rewriteMaxLag, tableDeltaMaxAge)
	}
}

// A stage whose pair is after the refresh's instant is not taken: pair N
// would be past what the refresh may fold. A refresh reads the newest
// snapshot at or before its instant, whose pairs are not after it, so this
// is asked of checkStage directly.
func TestAdoptStagedBase_pairAfterTheRefresh_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || prev == nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	start, seq, ok := parseStageDirName(filepath.Base(stage))
	if !ok {
		t.Fatal("fixture: the stage's name does not parse")
	}
	st := stageEntry{dir: stage, start: start, seq: seq}
	if a, why, _ := checkStage(context.Background(), FullTableConfig{At: r.min(4)}, "mydb", "orders", st, bmeta, fi, prev); a == nil {
		t.Fatalf("control: the stage is refused at min 4: %s", why)
	}
	a, why, keep := checkStage(context.Background(), FullTableConfig{At: r.min(1)}, "mydb", "orders", st, bmeta, fi, prev)
	if a != nil || keep || !strings.Contains(why, "-1m0s from this refresh's") {
		t.Fatalf("a stage of a pair after the refresh: adopted=%v why=%q", a != nil, why)
	}
}

// A chain over a full read whose pair is still the read's own place (its
// windows held nothing: the run had no cut) is not taken: B' would hold
// nothing more than the read, and the refresh without it resumes from the
// read itself (resumesFromFullRead), which a fold's file would end.
func TestAdoptStagedBase_chainStillAtTheFullRead_3681(t *testing.T) {
	noCompaction(t)
	r := &adoptRig{t: t, root: t.TempDir(), stages: t.TempDir(), t0: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)}
	zrows, znulls := zooRows()
	var rows []map[string]string
	for i, row := range zrows {
		m := map[string]string{}
		for j, c := range zooColumns(t) {
			if !znulls[i][j] {
				m[c.Name] = row[j]
			}
		}
		rows = append(rows, m)
	}
	r.base0 = writeBaseAt(t, r.root, r.t0, zooCreateTableSQL, rows, map[string]string{
		baseline.MetaKeySnapshotProducer: baseline.ProducerDump,
	})
	r.mustRefresh(r.min(1), 0, false)
	// PlanRewrite refuses this chain (step 4a, the same predicate), so the
	// stage is made from an unchecked plan: a stage left by a build before
	// that refusal, which the adoption must still turn down.
	base1 := filepath.Join(r.root, SnapshotDirName(r.min(1)), "mydb", "orders.parquet")
	if _, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base1, PKCols: pkColsIntID(), At: r.min(1)}); !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), "full read's own place") {
		t.Fatalf("PlanRewrite over a chain at the full read: %v, want a refusal naming the full read", err)
	} else {
		t.Logf("full-read refusal: %v", err)
	}
	requireKeyIndexRoom(t, r.stages)
	stage, err := StageRewrite(context.Background(), planUnchecked(t, base1, pkColsIntID()), StageConfig{Root: r.stages})
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if s := readStaged(t, stage); s.BinlogFile != "binlog.000007" || s.BinlogPos != 4 || s.CutEventID != 0 {
		t.Fatalf("fixture: pair 0 is not at the read's place: %+v", s)
	}
	buf := captureLogs(t)
	_, rep := r.mustRefresh(r.min(2), 0, true)
	if rep.DeltaStagedAdopted != "" || r.lastResume.bmeta.Producer != baseline.ProducerDump || r.lastResume.anchorMeta.BinlogPos != 4 {
		t.Fatalf("adopted %q; resume producer %q anchor %d", rep.DeltaStagedAdopted, r.lastResume.bmeta.Producer, r.lastResume.anchorMeta.BinlogPos)
	}
	if !logHas(buf, "WARN", "the full read's own place") {
		t.Fatalf("no Warn naming the full read:\n%s", buf)
	}
	mustExist(t, stage, false)
}

// failRead makes the seam read of path fail with an I/O error, for the test.
func failRead[T any](t *testing.T, seam *func(string) (T, error), path string) (restore func()) {
	t.Helper()
	prev := *seam
	*seam = func(p string) (T, error) {
		if p == path {
			var zero T
			return zero, &os.PathError{Op: "read", Path: p, Err: syscall.EIO}
		}
		return prev(p)
	}
	restore = func() { *seam = prev }
	t.Cleanup(restore)
	return restore
}

// A read that fails for another reason than the file not being there is no
// finding on the stage: it is kept with a Warn naming the error, the table is
// folded as without it (pair 3), and the next refresh, the read working
// again, takes it.
func TestAdoptStagedBase_unreadableKeepsTheStage_3681(t *testing.T) {
	for _, c := range []struct {
		name string
		fail func(*testing.T, *adoptRig, string) func()
	}{
		{"_SUCCESS", func(t *testing.T, _ *adoptRig, dir string) func() {
			return failRead(t, &stageStat, filepath.Join(dir, baseline.SuccessMarker))
		}},
		{"sidecar", func(t *testing.T, _ *adoptRig, dir string) func() {
			return failRead(t, &stageReadFile, filepath.Join(dir, StagedMarkerFile))
		}},
		{"size of B'", func(t *testing.T, _ *adoptRig, dir string) func() {
			return failRead(t, &stageStat, stagedFile(dir))
		}},
		{"bytes of B'", func(t *testing.T, _ *adoptRig, dir string) func() {
			return failRead(t, &stageOpen, stagedFile(dir))
		}},
		{"footer of B'", func(t *testing.T, _ *adoptRig, dir string) func() {
			return failRead(t, &stageFooter, stagedFile(dir))
		}},
		{"the chain's pair", func(t *testing.T, r *adoptRig, _ string) func() {
			base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
			_, ups := baseline.TableDeltaPaths(base, 1)
			return failRead(t, &stageFooter, ups)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, stage := adoptFixture(t)
			restore := c.fail(t, r, stage)
			buf := captureLogs(t)
			nb, rep := r.mustRefresh(r.min(4), 400, true)
			if rep.DeltaStagedAdopted != "" || rep.DeltaSeq != 3 {
				t.Fatalf("report = %+v, want pair 3 of the same chain", rep)
			}
			r.checkModel(nb, 400, r.min(4), "with the stage unreadable")
			mustExist(t, stagedFile(stage), true)
			if !logHas(buf, "WARN", "staged rewrite kept, not adopted", "input/output error") {
				t.Fatalf("no Warn naming the read error:\n%s", buf)
			}
			if logHas(buf, "WARN", "staged rewrite removed") {
				t.Fatalf("an unreadable stage was removed:\n%s", buf)
			}
			restore()
			r.add(450, ins(13, "thirteen"))
			nb, rep = r.mustRefresh(r.min(5), 500, true)
			if rep.DeltaStagedAdopted != stage {
				t.Fatalf("the read working again, the stage was not adopted: %+v", rep)
			}
			r.checkModel(nb, 500, r.min(5), "adopted once readable")
		})
	}
}

// A run stopped while it reads the bytes of B' keeps the stage.
func TestCheckStage_stoppedKeepsTheStage_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || prev == nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	start, seq, _ := parseStageDirName(filepath.Base(stage))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a, why, keep := checkStage(ctx, FullTableConfig{At: r.min(4)}, "mydb", "orders", stageEntry{dir: stage, start: start, seq: seq}, bmeta, fi, prev)
	if a != nil || !keep || !strings.Contains(why, "context canceled") {
		t.Fatalf("adopted %v keep %v why %q", a != nil, keep, why)
	}
}

// stageCRC32C, read a few bytes at a time, is baselineintegrity.CRC32CFile.
func TestStageCRC32C_isTheIntegrityCRC_3681(t *testing.T) {
	_, stage := adoptFixture(t)
	path := stagedFile(stage)
	want, err := baselineintegrity.CRC32CFile(path)
	if err != nil {
		t.Fatal(err)
	}
	prev := stageCRCChunk
	t.Cleanup(func() { stageCRCChunk = prev })
	for _, n := range []int{1, 7, 4096, prev} {
		stageCRCChunk = n
		got, err := stageCRC32C(context.Background(), path)
		if err != nil || got != want {
			t.Fatalf("chunk %d: %s %v, want %s", n, got, err, want)
		}
	}
	if s := readStaged(t, stage); s.CRC32C != want {
		t.Fatalf("the sidecar records %s, the integrity CRC is %s", s.CRC32C, want)
	}
}

// A stage that cannot be removed is said at Warn, with what it was being
// removed for; "removed" is said only of one that was.
func TestAdoptStagedBase_removalFails_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	edit := readStaged(t, stage)
	edit.CRC32C = "00000000"
	writeSidecar(t, stage, edit)
	prev := stageRemoveAll
	stageRemoveAll = func(string) error { return &os.PathError{Op: "unlinkat", Path: stage, Err: syscall.EBUSY} }
	t.Cleanup(func() { stageRemoveAll = prev })
	buf := captureLogs(t)
	nb, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != "" || rep.DeltaSeq != 3 {
		t.Fatalf("report = %+v", rep)
	}
	r.checkModel(nb, 400, r.min(4), "with the stage not removable")
	if !logHas(buf, "WARN", "could not remove a staged rewrite", "schema=mydb", "table=orders", "CRC-32C is", "device or resource busy") {
		t.Fatalf("no Warn for the failed removal:\n%s", buf)
	}
	if logHas(buf, "WARN", "staged rewrite removed") {
		t.Fatalf("a stage that was not removed was said removed:\n%s", buf)
	}
	mustExist(t, stage, true)
}

// A stage of another chain whose sidecar does not read: the reason says so,
// not only "another chain", and it is removed at Warn.
func TestAdoptStagedBase_otherChainUnreadableSidecar_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	other := filepath.Join(filepath.Dir(stage), stageDirName(r.t0.Add(-time.Hour), 1))
	if err := os.Rename(stage, other); err != nil {
		t.Fatal(err)
	}
	failRead(t, &stageReadFile, filepath.Join(other, StagedMarkerFile))
	buf := captureLogs(t)
	r.mustRefresh(r.min(4), 400, true)
	if !logHas(buf, "WARN", "staged rewrite removed, not adopted", "its sidecar cannot be read to tell whether it was adopted", "input/output error") {
		t.Fatalf("the reason does not name the sidecar's error:\n%s", buf)
	}
	mustExist(t, other, false)
}

// B' copied, not linked (StagedRoot on another filesystem): adopted all the
// same, said at Warn, and without a key index beside the new base, which a
// copy cannot carry. The times are not whole seconds, which the footers
// round: the refresh after still knows the stage was adopted (Info, no Warn).
func TestAdoptStagedBase_copiedAcrossFilesystems_3681(t *testing.T) {
	r := newAdoptRig(t)
	frac := func(n int, ms int) time.Time { return r.min(n).Add(time.Duration(ms) * time.Millisecond) }
	r.add(50, ins(9, "nine"))
	r.mustRefresh(frac(1, 300), 100, false)
	r.add(150, del(2))
	r.mustRefresh(frac(2, 400), 200, false)
	stage := r.stage(frac(2, 400))
	r.add(250, upd(9, "nine-v2"))
	prevLink := linkFile
	linkFile = func(string, string) error { return syscall.EXDEV }
	t.Cleanup(func() { linkFile = prevLink })
	buf := captureLogs(t)
	nb, rep := r.mustRefresh(frac(4, 700), 300, true)
	linkFile = prevLink
	if rep.DeltaStagedAdopted != stage {
		t.Fatalf("report = %+v, want the stage adopted", rep)
	}
	r.checkModel(nb, 300, frac(4, 700), "after the copied adoption")
	a, _ := os.Stat(stagedFile(stage))
	b, _ := os.Stat(nb)
	if os.SameFile(a, b) {
		t.Fatal("fixture: the base was linked")
	}
	if bound, err := keyidx.Bound(nb); err != nil || bound {
		t.Fatalf("a key index beside a copied base: bound %v, err %v", bound, err)
	}
	if !logHas(buf, "WARN", "staged rewrite copied across filesystems", stage) {
		t.Fatalf("no Warn for the copy:\n%s", buf)
	}
	buf2 := captureLogs(t)
	r.add(350, ins(12, "twelve"))
	nb, _ = r.mustRefresh(frac(5, 100), 400, true)
	r.checkModel(nb, 400, frac(5, 100), "the refresh after")
	mustExist(t, stage, false)
	if !logHas(buf2, "INFO", "staged rewrite removed", "it was adopted") || logHas(buf2, "WARN") {
		t.Fatalf("the copied stage was not removed at Info:\n%s", buf2)
	}
}

// A quiet table: the stage is at the chain's newest pair and nothing changed
// since. Adopted, pair 0 empty over it, the table the model; the refresh with
// changes after it folds them and removes the stage at Info.
func TestAdoptStagedBase_quietTable_3681(t *testing.T) {
	r, stage1 := adoptFixture(t)
	stage2 := r.stage(r.min(3))
	nb, rep := r.mustRefresh(r.min(4), 300, true)
	if rep.DeltaStagedAdopted != stage2 || rep.DeltaSeq != 0 {
		t.Fatalf("report = %+v, want the stage at the newest pair adopted", rep)
	}
	// Pair 0 is written empty (a chain's start marker), and its arithmetic,
	// nothing in and nothing out, closes.
	if !rep.DeltaPairWritten || !rep.ArithmeticChecked || len(rep.ArithmeticProblems) != 0 {
		t.Fatalf("pair written %v, arithmetic checked %v, problems %v", rep.DeltaPairWritten, rep.ArithmeticChecked, rep.ArithmeticProblems)
	}
	r.checkModel(nb, 300, r.min(4), "the quiet adoption")
	mustExist(t, stage1, false)
	buf := captureLogs(t)
	nb, rep = r.mustRefresh(r.min(5), 400, true)
	if rep.DeltaStagedAdopted != "" || !rep.ArithmeticChecked || len(rep.ArithmeticProblems) != 0 {
		t.Fatalf("the refresh after: %+v", rep)
	}
	r.checkModel(nb, 400, r.min(5), "the refresh after the quiet adoption")
	mustExist(t, stage2, false)
	if !logHas(buf, "INFO", "staged rewrite removed", "it was adopted") || logHas(buf, "WARN") {
		t.Fatalf("the stage was not removed at Info:\n%s", buf)
	}
}

// The lag is pair N's age, not the chain's: a chain that started longer ago
// than rewriteMaxLag is adopted when its pair N is younger than that.
func TestAdoptStagedBase_lagIsThePairs_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	prev := rewriteMaxLag
	rewriteMaxLag = 3 * time.Minute // the chain started 4 minutes before the refresh, pair 1 2 minutes
	t.Cleanup(func() { rewriteMaxLag = prev })
	nb, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted != stage {
		t.Fatalf("report = %+v, want the stage adopted", rep)
	}
	r.checkModel(nb, 400, r.min(4), "adopted under a short lag")
}

// A run with StagedRoot set where no table can take a stage says why once.
func TestStagedRootIgnored_3681(t *testing.T) {
	ok := FullTableConfig{StagedRoot: "/s", TableDeltas: true, OutputFormat: OutputFormatParquet, BaselineSrc: "/b"}
	if why := stagedRootIgnored(ok); why != "" {
		t.Fatalf("a run that looks for stages: %q", why)
	}
	none := ok
	none.StagedRoot = ""
	none.AllowGaps = true
	if why := stagedRootIgnored(none); why != "" {
		t.Fatalf("no StagedRoot: %q", why)
	}
	for _, c := range []struct {
		name string
		edit func(*FullTableConfig)
		want string
	}{
		{"deltas off", func(c *FullTableConfig) { c.TableDeltas = false }, "table deltas are off"},
		{"mydumper", func(c *FullTableConfig) { c.OutputFormat = OutputFormatMydumper }, "writes mydumper"},
		{"s3", func(c *FullTableConfig) { c.BaselineSrc = "s3://b/p" }, "read from S3"},
		{"gaps", func(c *FullTableConfig) { c.AllowGaps = true }, "accepts gaps"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := ok
			c.edit(&cfg)
			if why := stagedRootIgnored(cfg); !strings.Contains(why, c.want) {
				t.Fatalf("why = %q, want %q", why, c.want)
			}
			// Through the run: said before the index is reached.
			cfg.IndexDSN, cfg.Tables, cfg.OutputDir = "nobody:x@tcp(127.0.0.1:1)/none", []string{"mydb.orders"}, t.TempDir()
			buf := captureLogs(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = ReconstructTables(ctx, cfg)
			if !logHas(buf, "WARN", "staged rewrites are not looked for in this run", c.want) {
				t.Fatalf("no Warn from the run:\n%s", buf)
			}
		})
	}
}

// A stage whose _SUCCESS or sidecar does not read has no pair time to bound
// it by: its directory's age bounds it. Written more than rewriteMaxLag before
// the refresh, it is removed with a Warn naming both; younger, it is kept
// (TestAdoptStagedBase_unreadableKeepsTheStage_3681).
func TestAdoptStagedBase_unreadableAndOld_3681(t *testing.T) {
	for _, c := range []struct {
		name string
		fail func(*testing.T, string) func()
	}{
		{"_SUCCESS", func(t *testing.T, dir string) func() {
			return failRead(t, &stageStat, filepath.Join(dir, baseline.SuccessMarker))
		}},
		{"sidecar", func(t *testing.T, dir string) func() {
			return failRead(t, &stageReadFile, filepath.Join(dir, StagedMarkerFile))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, stage := adoptFixture(t)
			old := r.min(4).Add(-rewriteMaxLag - time.Minute)
			if err := os.Chtimes(stage, old, old); err != nil {
				t.Fatal(err)
			}
			c.fail(t, stage)
			buf := captureLogs(t)
			nb, rep := r.mustRefresh(r.min(4), 400, true)
			if rep.DeltaStagedAdopted != "" || rep.DeltaSeq != 3 {
				t.Fatalf("report = %+v", rep)
			}
			r.checkModel(nb, 400, r.min(4), "with an old unreadable stage")
			mustExist(t, stage, false)
			if !logHas(buf, "WARN", "staged rewrite removed, not adopted", "input/output error", "it was written 16m0s before this refresh") {
				t.Fatalf("no Warn naming the read error and the age:\n%s", buf)
			}
		})
	}
	// The directory's age unreadable too: kept, nothing known of it.
	r, stage := adoptFixture(t)
	failRead(t, &stageReadFile, filepath.Join(stage, StagedMarkerFile))
	failRead(t, &stageStat, stage)
	buf := captureLogs(t)
	r.mustRefresh(r.min(4), 400, true)
	mustExist(t, stagedFile(stage), true)
	if !logHas(buf, "WARN", "staged rewrite kept", "its directory's age cannot be read either") {
		t.Fatalf("no Warn for the unreadable age:\n%s", buf)
	}
}

// A stage whose sidecar does not read is judged by its directory's age
// against the configured lag bound (FullTableConfig.RewriteMaxLag), not the
// default: 16 minutes old under a 30-minute bound is kept, 3 minutes old
// under a 2-minute bound is removed.
func TestAdoptStagedBase_unreadableAgeUsesConfiguredLag_3681(t *testing.T) {
	for _, c := range []struct {
		name string
		age  time.Duration
		lag  time.Duration
		kept bool
		log  []string
	}{
		{"older than the default, within the config", 16 * time.Minute, 30 * time.Minute, true, []string{"WARN", "staged rewrite kept"}},
		{"within the default, past the config", 3 * time.Minute, 2 * time.Minute, false, []string{"WARN", "staged rewrite removed", "at most 2m0s"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, stage := adoptFixture(t)
			base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
			bmeta, err := baseline.ReadParquetMetadata(base)
			if err != nil {
				t.Fatal(err)
			}
			prevDelta, err := readTableDelta(context.Background(), base, bmeta)
			if err != nil || prevDelta == nil {
				t.Fatal(err)
			}
			old := r.min(4).Add(-c.age)
			if err := os.Chtimes(stage, old, old); err != nil {
				t.Fatal(err)
			}
			failRead(t, &stageReadFile, filepath.Join(stage, StagedMarkerFile))
			buf := captureLogs(t)
			cfg := FullTableConfig{At: r.min(4), StagedRoot: r.stages, RewriteMaxLag: c.lag}
			if a := adoptStagedBase(context.Background(), cfg, "mydb", "orders", base, bmeta, prevDelta); a != nil {
				t.Fatal("a stage whose sidecar does not read was adopted")
			}
			mustExist(t, stage, c.kept)
			if !logHas(buf, c.log[0], c.log[1:]...) {
				t.Fatalf("no %s naming %q:\n%s", c.log[0], c.log[1:], buf)
			}
		})
	}
}

// The chain's own pair does not read, and the stage's pair is past the lag:
// the lag, read from the sidecar, decides first, and the stage is removed.
func TestAdoptStagedBase_unreadablePairPastTheLag_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	_, ups := baseline.TableDeltaPaths(base, 1)
	failRead(t, &stageFooter, ups)
	prev := rewriteMaxLag
	rewriteMaxLag = time.Minute
	t.Cleanup(func() { rewriteMaxLag = prev })
	buf := captureLogs(t)
	r.mustRefresh(r.min(4), 400, true)
	mustExist(t, stage, false)
	if !logHas(buf, "WARN", "staged rewrite removed, not adopted", "at most 1m0s before it is taken") {
		t.Fatalf("no Warn for the lag:\n%s", buf)
	}
}

// A run stopped while it checks the stage keeps it, at Info: no Warn that
// says the stage could not be read.
func TestAdoptStagedBase_stoppedWhileChecked_3681(t *testing.T) {
	r, stage := adoptFixture(t)
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	prevDelta, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || prevDelta == nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	buf := captureLogs(t)
	cfg := FullTableConfig{At: r.min(4), StagedRoot: r.stages}
	if a := adoptStagedBase(ctx, cfg, "mydb", "orders", base, bmeta, prevDelta); a != nil {
		t.Fatal("a stopped run adopted the stage")
	}
	mustExist(t, stagedFile(stage), true)
	if !logHas(buf, "INFO", "staged rewrite kept: the run was stopped", "context canceled") || logHas(buf, "WARN") {
		t.Fatalf("want one Info and no Warn:\n%s", buf)
	}
}

// A panic in a table's run after it adopted a stage: the stage is removed as
// for a failure, and the panic goes on carrying the StagedAdoptionError, which
// the table's failure keeps (recoverTableFold), so a job that stages rewrites
// reads it.
func TestGuardAdoption_aPanicAfterTheAdoption_3681(t *testing.T) {
	stage := filepath.Join(t.TempDir(), SnapshotDirName(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))+"-000002")
	if err := os.MkdirAll(filepath.Join(stage, "mydb"), 0o755); err != nil {
		t.Fatal(err)
	}
	res := tableResume{staged: stage}
	var mu sync.Mutex
	var errs []error
	var failures []TableFailure
	func() {
		defer recoverTableFold("mydb", "orders", &mu, &errs, &failures)
		_ = func() (err error) {
			defer guardAdoption(context.Background(), &err, res, "mydb", "orders")
			panic("boom after the adoption")
		}()
	}()
	mustExist(t, stage, false)
	if len(failures) != 1 {
		t.Fatalf("failures = %v", failures)
	}
	var ae *StagedAdoptionError
	if !errors.As(failures[0].Err, &ae) || ae.Seq != 2 || !strings.Contains(failures[0].Err.Error(), "boom after the adoption") {
		t.Fatalf("the table's failure is %v, want the StagedAdoptionError of pair 2 naming the panic", failures[0].Err)
	}
	// No panic: the error is failedAdoption's, as before.
	stage2 := stage + "x"
	if err := os.MkdirAll(stage2, 0o755); err != nil {
		t.Fatal(err)
	}
	err := func() (err error) {
		defer guardAdoption(context.Background(), &err, tableResume{staged: stage2}, "mydb", "orders")
		return errors.New("pair 0 cannot be written")
	}()
	if !errors.As(err, &ae) {
		t.Fatalf("err = %v", err)
	}
}

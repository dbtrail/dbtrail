package reconstruct

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
)

// The refresh side of #3681, step 3: a refresh takes a rewrite staged outside
// it (StageRewrite) as the table's base, in place of rewriting the table in
// line, when every check passes. Off unless FullTableConfig.StagedRoot is set.
//
// B' (the stage's file) holds the table's base with pairs 0..N of its chain
// folded in, stamped as a rewrite at pair N's cut would be. A refresh that
// adopts it changes five things together, and nothing else: the base path,
// the base footer, the base time (pair N's), the chain (none: B' holds it),
// and so the fetch floor, from the footer of B', which is pair N's anchor. The
// window it then reads runs from pair N's cut to this refresh's: the pairs of
// the chain after N are read again from the index, not carried. Publication
// is the ordinary one over a base with no chain (publishWithTableDelta with
// prev nil): B' is carried into the snapshot, with its key index, and pair 0
// of a new chain over it holds the window.
//
// Who touches a stage directory, and with what lock: StageRewrite (step 4's
// job) is the only writer of a finished name, and it writes one only by an
// atomic rename of finished work; the only other thing it removes under a
// final name is a directory without _SUCCESS, which a refresh never adopts.
// The refresh's goroutine for that one table is the only remover of a
// finished stage. No lock is shared: the rename is what makes a stage appear
// whole, and two refreshes of one table do not run at once. A stage renamed
// into place after the refresh listed the directory is seen by the next one.
// A refresh lists the table's staging directory once, adopts only a directory
// whose name is
// stageDirName for the table's current chain and pair, and leaves every name
// that is not stage-shaped alone: StageRewrite's working directories live in
// the same directory, locked, while it folds.

// rewriteMaxLag is the most a staged rewrite's pair N may be older than the
// refresh that adopts it (FullTableConfig.At). Past it the stage is removed.
//
// It bounds two things. The window an adopting refresh reads from the index
// starts at pair N's time, so this is how much more than an ordinary refresh
// it reads; and a refresh that fails after adopting keeps the stage for the
// next one, so this is what ends a stage whose adoption keeps failing.
//
// From below: it must outlast building a stage of the largest table plus one
// refresh interval, or a large table (the reason stages exist) is never
// adopted. From above: it must stay well below how long the index keeps
// events (the window from pair N is read from the live index or its
// archives) and below where the daemon ends chains for their start
// (FullTableConfig.ChainStartFloor, drawn from that retention; the chain an
// adoption starts begins at pair N's time) and for their age
// (tableDeltaMaxAge). A var so tests can reach the rule.
var rewriteMaxLag = 15 * time.Minute

// stageDirName is the name of the stage of the chain that starts at
// chainStart, at pair seq: the name StageDir gives it.
func stageDirName(chainStart time.Time, seq int) string {
	return SnapshotDirName(chainStart) + fmt.Sprintf("-%06d", seq)
}

// parseStageDirName reads a stage directory's name back: ok only for a name
// that is exactly stageDirName of what it parses to, so a working directory,
// a name with another time spelling or another number of digits is not a
// stage.
func parseStageDirName(name string) (chainStart time.Time, seq int, ok bool) {
	i := strings.LastIndexByte(name, '-')
	if i < 0 || len(name)-i-1 != 6 {
		return time.Time{}, 0, false
	}
	for _, c := range name[i+1:] {
		if c < '0' || c > '9' {
			return time.Time{}, 0, false
		}
	}
	seq, err := strconv.Atoi(name[i+1:])
	if err != nil {
		return time.Time{}, 0, false
	}
	start, ok := parseDirTimestamp(name[:i])
	if !ok || stageDirName(start, seq) != name {
		return time.Time{}, 0, false
	}
	return start, seq, true
}

// tableResume is where a table's fold starts: its base, the base's time and
// footer, the chain beside it, and the fetch's floor and anchor (fetchFloor).
// staged is the stage directory the base was taken from, "" when the base is
// the snapshot's own.
type tableResume struct {
	basePath     string
	snapshotTime time.Time
	bmeta        baseline.DumpMetadata
	prev         *tableDelta
	fetchSince   time.Time
	anchorMeta   baseline.DumpMetadata
	staged       string
}

// resumeTable reads the chain beside a table's base (#1638), takes a staged
// rewrite in place of the two when one passes every check (#3681), and
// decides where the fetch resumes. Only a run with table deltas, writing
// Parquet, over a local base reads a chain; only such a run, with StagedRoot
// set and AllowGaps off, on a table not read again alone (overridden) and not
// a PostgreSQL one, looks for a stage.
func resumeTable(ctx context.Context, cfg FullTableConfig, schema, table string, overridden bool,
	basePath string, snapshotTime time.Time, bmeta baseline.DumpMetadata) (tableResume, error) {
	r := tableResume{basePath: basePath, snapshotTime: snapshotTime, bmeta: bmeta, fetchSince: snapshotTime, anchorMeta: bmeta}
	if !cfg.TableDeltas || cfg.OutputFormat != OutputFormatParquet || strings.HasPrefix(basePath, "s3://") {
		return r, nil
	}
	prev, err := readTableDelta(ctx, basePath, bmeta)
	if err != nil {
		return r, err
	}
	r.prev = prev
	// Not under AllowGaps: the window from pair N is read again from the
	// index, and a gap accepted there would drop events the chain holds,
	// which the refresh without the stage keeps.
	if cfg.StagedRoot != "" && !overridden && !cfg.AllowGaps && bmeta.LSN == 0 && bmeta.PGRelation == "" {
		if a := adoptStagedBase(cfg, schema, table, basePath, bmeta, prev); a != nil {
			// The five together: a base taken without its own anchor, or with
			// the old chain still beside it, folds a window twice or not at all.
			r.basePath, r.bmeta, r.snapshotTime, r.prev, r.staged = a.path, a.meta, a.meta.SnapshotTimestamp, nil, a.dir
		}
	}
	r.fetchSince, r.anchorMeta = fetchFloor(r.snapshotTime, r.bmeta, r.prev)
	return r, nil
}

// stagedBase is a stage that passed every check: its directory, B' and the footer
// of B'.
type stagedBase struct {
	dir, path string
	meta      baseline.DumpMetadata
}

// stageEntry is a stage-shaped directory under a table's staging directory.
type stageEntry struct {
	dir   string
	start time.Time
	seq   int
}

// adoptStagedBase returns the stage of the table's current chain to fold
// from, or nil. It never fails the table: a stage it cannot read or use is
// a reason not to adopt, and the table is folded exactly as without it.
//
// It adopts the stage of the current chain with the highest pair at or below
// the chain's newest, and only when:
//
//  1. it is finished (baseline.SuccessMarker), its sidecar reads and names
//     this table and B' where a stage puts it, and the size and footer of B' are
//     the sidecar's;
//  2. the CRC-32C of B' is the sidecar's (the snapshot that takes B' certifies
//     whatever bytes it is given);
//  3. it is of this lineage: the chain's start, the base's anchor and size
//     are the sidecar's, and the chain still holds pair N, whole or inside a
//     range pair a minor compaction wrote; and pair N is not still the place
//     of the full read the base is (resumesFromFullRead);
//  4. pair N is no older than rewriteMaxLag at cfg.At, and not after it.
//
// A stage that fails a check is removed with a Warn naming why: nothing makes
// it pass later. A stage of another chain, or of a pair the chain does not
// hold, is removed the same way, at Info when it is the one the table's base
// was taken from (the refresh after an adoption: its chain starts at the
// stage's pair, so the stage is of another chain by then). The stage adopted
// is NOT removed: it goes once the snapshot that took it is published, which
// is the next refresh's finding above. Stages of the same chain at an earlier
// pair are removed at Info once a later one is adopted.
func adoptStagedBase(cfg FullTableConfig, schema, table, basePath string, bmeta baseline.DumpMetadata, prev *tableDelta) *stagedBase {
	tableDir := filepath.Join(cfg.StagedRoot, schema, table)
	entries, err := os.ReadDir(tableDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		slog.Warn("cannot list the table's staged rewrites; folding the table without them",
			"schema", schema, "table", table, "dir", tableDir, "error", err)
		return nil
	}
	var stages []stageEntry
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if start, seq, ok := parseStageDirName(e.Name()); ok {
			stages = append(stages, stageEntry{dir: filepath.Join(tableDir, e.Name()), start: start, seq: seq})
		}
	}
	if len(stages) == 0 {
		return nil
	}
	baseInfo, err := os.Stat(basePath)
	if err != nil {
		slog.Warn("cannot size the table's base to compare it with a staged rewrite; folding the table without one",
			"schema", schema, "table", table, "base", basePath, "error", err)
		return nil
	}
	chain := prev != nil && !prev.Legacy && len(prev.Chain.Files) > 0
	ofChain := func(st stageEntry) bool {
		return chain && st.start.Equal(prev.Meta.DeltaChainStart) && st.seq <= prev.Meta.DeltaSeq
	}
	var pick *stageEntry
	for i := range stages {
		if ofChain(stages[i]) && (pick == nil || stages[i].seq > pick.seq) {
			pick = &stages[i]
		}
	}
	for _, st := range stages {
		if ofChain(st) {
			continue
		}
		info, why := otherLineage(st, prev, basePath, baseInfo, bmeta, chain)
		discardStage(st.dir, schema, table, why, info)
	}
	if pick == nil {
		return nil
	}
	a, why := checkStage(cfg, schema, table, *pick, bmeta, baseInfo, prev)
	if a == nil {
		discardStage(pick.dir, schema, table, why, false)
		return nil
	}
	for _, st := range stages {
		if ofChain(st) && st.seq < pick.seq {
			discardStage(st.dir, schema, table, fmt.Sprintf("a stage of the same chain at pair %d is taken instead", pick.seq), true)
		}
	}
	return a
}

// otherLineage says why a stage that is not of the table's current chain and
// pairs is removed, and whether that is the ordinary end of an adopted stage
// (info) rather than a stage that was never taken.
func otherLineage(st stageEntry, prev *tableDelta, basePath string, baseInfo os.FileInfo, bmeta baseline.DumpMetadata, chain bool) (info bool, why string) {
	if _, err := os.Stat(filepath.Join(st.dir, baseline.SuccessMarker)); err == nil {
		if s, err := ReadStagedRewrite(st.dir); err == nil && s.File != "" {
			bPath := filepath.Join(st.dir, s.File)
			// Taken by an earlier refresh: the table's base is B' (linked, or
			// copied with the same size and a chain that starts at pair N),
			// or a rewrite folded from B' (its footer names B' as its source).
			if bi, err := os.Stat(bPath); err == nil && os.SameFile(bi, baseInfo) {
				return true, "it was adopted: the table's base is its file"
			}
			if chain && prev.Meta.DeltaChainStart.Equal(s.SnapshotTimestamp) && baseInfo.Size() == s.Size {
				return true, "it was adopted: the table's chain starts at its pair and its base is its size"
			}
			if bmeta.DerivedFromPath == bPath {
				return true, "it was adopted: the table's base was folded from its file"
			}
		}
	}
	switch {
	case !chain:
		return false, "the table has no chain of deltas beside it now"
	case !st.start.Equal(prev.Meta.DeltaChainStart):
		return false, fmt.Sprintf("it is of another chain (it starts at %s; the table's chain starts at %s)",
			st.start.UTC().Format(time.RFC3339), prev.Meta.DeltaChainStart.UTC().Format(time.RFC3339))
	default:
		return false, fmt.Sprintf("it names pair %d, and the table's chain ends at pair %d", st.seq, prev.Meta.DeltaSeq)
	}
}

// checkStage runs the checks adoptStagedBase lists on the stage of the
// current chain it picked, cheapest first, the CRC last. why is set when the
// stage is not taken.
func checkStage(cfg FullTableConfig, schema, table string, st stageEntry, bmeta baseline.DumpMetadata,
	baseInfo os.FileInfo, prev *tableDelta) (*stagedBase, string) {
	if _, err := os.Stat(filepath.Join(st.dir, baseline.SuccessMarker)); err != nil {
		// A stage is renamed into place finished, so this name was never one
		// a stage left (or it was damaged since): nothing will finish it.
		return nil, "it is not finished (" + err.Error() + ")"
	}
	s, err := ReadStagedRewrite(st.dir)
	if err != nil {
		return nil, "its sidecar cannot be read (" + err.Error() + ")"
	}
	want := filepath.Join(schema, table+".parquet")
	switch {
	case s.Schema != schema || s.Table != table:
		return nil, fmt.Sprintf("its sidecar names table %s.%s", s.Schema, s.Table)
	case s.File != want:
		return nil, fmt.Sprintf("its sidecar names file %q, not %q", s.File, want)
	}
	// 3. Lineage.
	switch {
	case !s.ChainStart.Equal(prev.Meta.DeltaChainStart) || s.Seq != st.seq:
		return nil, fmt.Sprintf("its sidecar names chain %s pair %d, and its directory chain %s pair %d",
			s.ChainStart.UTC().Format(time.RFC3339), s.Seq, st.start.UTC().Format(time.RFC3339), st.seq)
	case s.BaseAnchor != baseAnchorString(bmeta) || s.BaseSize != baseInfo.Size():
		return nil, fmt.Sprintf("it was folded from another base (anchor %s, %d bytes; the table's base is %s, %d bytes)",
			s.BaseAnchor, s.BaseSize, baseAnchorString(bmeta), baseInfo.Size())
	}
	if why := chainHoldsPair(prev, s); why != "" {
		return nil, why
	}
	// A chain whose pair N still names the full read's own place (its
	// windows were empty) holds nothing B' could save, and the refresh
	// without the stage resumes from the read itself, which is what decides
	// reading the window by id or waiting for capture to pass the read
	// (#3497, resumesFromFullRead). B' is a fold's file and would end that.
	if resumesFromFullRead(bmeta, baseline.DumpMetadata{BinlogFile: s.BinlogFile, BinlogPos: s.BinlogPos, CutEventID: s.CutEventID, EventMark: s.EventMark}) {
		return nil, "its pair is still the full read's own place, so there is nothing to save and the refresh resumes from the read"
	}
	// 4. Lag.
	if lag := cfg.At.Sub(s.SnapshotTimestamp); lag < 0 || lag > rewriteMaxLag {
		return nil, fmt.Sprintf("its pair was written at %s, %s from this refresh's %s (at most %s before it is taken)",
			s.SnapshotTimestamp.UTC().Format(time.RFC3339), lag.Round(time.Second), cfg.At.UTC().Format(time.RFC3339), rewriteMaxLag)
	}
	// 1. The file is the sidecar's.
	path := filepath.Join(st.dir, s.File)
	fi, err := os.Stat(path)
	if err != nil {
		return nil, "its file cannot be read (" + err.Error() + ")"
	}
	if fi.Size() != s.Size {
		return nil, fmt.Sprintf("its file holds %d bytes, and its sidecar says %d", fi.Size(), s.Size)
	}
	// The CREATE TABLE and the source flavor are not compared here: B' of
	// this lineage was folded from this base (anchor and size above), and the
	// CRC below says its bytes are the ones written then. PlanRewrite refuses
	// a PostgreSQL base, and the stage copies the base's CREATE TABLE.
	meta, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		return nil, "its file's footer cannot be read (" + err.Error() + ")"
	}
	if err := checkStagedFooter(path, &s); err != nil {
		return nil, err.Error()
	}
	// 2. The bytes.
	sum, err := baselineintegrity.CRC32CFile(path)
	if err != nil {
		return nil, "its file cannot be checksummed (" + err.Error() + ")"
	}
	if sum != s.CRC32C {
		return nil, fmt.Sprintf("its file's CRC-32C is %s, and its sidecar says %s", sum, s.CRC32C)
	}
	return &stagedBase{dir: st.dir, path: path, meta: meta}, ""
}

// chainHoldsPair says why the table's chain does not hold the stage's pair N,
// "" when it does: a pair or a range pair of the chain spans N, and a file
// of the same shape as the one staged records the stage's anchor.
func chainHoldsPair(prev *tableDelta, s StagedRewrite) string {
	for _, f := range prev.Chain.Files {
		if f.SeqLo > s.Seq || s.Seq > f.Seq {
			continue
		}
		if f.Seq != s.Seq || f.SeqLo != s.SeqLo {
			// N inside a range pair (a minor compaction folded it in): B' is
			// still the chain's state at N, and the window from N's anchor is
			// read from the index, not from this file.
			return ""
		}
		m, err := baseline.ReadParquetMetadata(f.Upserts)
		if err != nil {
			return fmt.Sprintf("the chain's pair %d cannot be read to compare with the stage (%v)", f.Seq, err)
		}
		if m.BinlogFile != s.BinlogFile || m.BinlogPos != s.BinlogPos || m.LastEventID != s.LastEventID ||
			m.CutEventID != s.CutEventID || !m.SnapshotTimestamp.Equal(s.SnapshotTimestamp) {
			return fmt.Sprintf("the chain's pair %d records %s:%d at %s, and the stage %s:%d at %s", f.Seq,
				m.BinlogFile, m.BinlogPos, m.SnapshotTimestamp.UTC().Format(time.RFC3339),
				s.BinlogFile, s.BinlogPos, s.SnapshotTimestamp.UTC().Format(time.RFC3339))
		}
		return ""
	}
	return fmt.Sprintf("the table's chain holds no pair %d", s.Seq)
}

// discardStage removes a stage the refresh does not take, saying why.
func discardStage(dir, schema, table, why string, info bool) {
	level := slog.LevelWarn
	msg := "staged rewrite removed, not adopted: the table is folded as it would be without it"
	if info {
		level = slog.LevelInfo
		msg = "staged rewrite removed"
	}
	slog.Log(context.Background(), level, msg, "schema", schema, "table", table, "stage", dir, "reason", why)
	if err := os.RemoveAll(dir); err != nil {
		slog.Warn("could not remove a staged rewrite; the next refresh tries again", "dir", dir, "error", err)
	}
}

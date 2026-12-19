package reconstruct

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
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
// atomic rename of finished work. Under a final name it removes two things: a
// directory without _SUCCESS, which a refresh never adopts, and its own stage
// when the staging directory cannot be synced after the rename. A refresh may
// have linked B' into a snapshot in between; the link keeps the file, so
// that snapshot is whole, and the refresh after it finds no stage. Apart from
// that, the refresh's goroutine for that one table is the only remover of a
// finished stage. No lock is shared: the rename is what makes a stage appear
// whole, and two refreshes of one table do not run at once. A stage renamed
// into place after the refresh listed the directory is seen by the next one.
// A refresh lists the table's staging directory once, adopts only a directory
// whose name is stageDirName for the table's current chain and pair, and
// leaves every name that is not stage-shaped alone: StageRewrite's working
// directories live in the same directory, locked, while it folds.

// rewriteMaxLag is the default of the most a staged rewrite's pair N may be
// older than the refresh that adopts it (FullTableConfig.At). Past it the stage is removed.
//
// It bounds two things. The window an adopting refresh reads from the index
// starts at pair N's time, so this is how much more than an ordinary refresh
// it reads; and a stage the refresh could not read (kept, see checkStage)
// stays at most this long: past it the stage is removed by its pair's time
// when its sidecar reads, and by its directory's age (unreadableStage: the
// time its last file was written, which is after pair N's) when it does not.
//
// From below: it must outlast building a stage of the largest table plus one
// refresh interval, or a large table (the reason stages exist) is never
// adopted. From above: it must stay well below how long the index keeps
// events (the window from pair N is read from the live index or its
// archives) and below where the daemon ends chains for their start
// (FullTableConfig.ChainStartFloor, drawn from that retention; the chain an
// adoption starts begins at pair N's time) and for their age
// (tableDeltaMaxAge). FullTableConfig.RewriteMaxLag sets it; this var is the
// value a zero there takes (DefaultRewriteMaxLag), a var so tests can reach
// the rule.
var rewriteMaxLag = DefaultRewriteMaxLag

// Test seams over the reads and the removal of a stage. Production never
// reassigns them: they let a test fail one read with an I/O error, which a
// file mode cannot do for a test run as root.
var (
	stageStat      = os.Stat
	stageReadFile  = os.ReadFile
	stageOpen      = os.Open
	stageFooter    = baseline.ReadParquetMetadata
	stageRemoveAll = os.RemoveAll
	// stageCRCChunk is how much of B' is read between two looks at the
	// context while its CRC-32C is taken.
	stageCRCChunk = 4 << 20
)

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

// stagedRootIgnored says why a run with StagedRoot set looks for no stage
// in any table (resumeTable), "" when it does or StagedRoot is unset: said
// once per run, so a root set where it cannot work is not silent.
func stagedRootIgnored(cfg FullTableConfig) string {
	switch {
	case cfg.StagedRoot == "":
		return ""
	case !cfg.TableDeltas:
		return "table deltas are off, and a stage is taken only in place of a table's chain"
	case cfg.OutputFormat != OutputFormatParquet:
		return fmt.Sprintf("the run writes %s, and a stage is taken only by a run writing Parquet", cfg.OutputFormat)
	case strings.HasPrefix(cfg.BaselineSrc, "s3://"):
		return "the snapshots are read from S3, and a stage is taken only over local snapshots"
	case cfg.AllowGaps:
		return "the run accepts gaps, and the window a stage reads again from the index would drop events the chain holds"
	}
	return ""
}

// tableResume is where a table's fold starts: its base, the base's time and
// footer, the chain beside it, and the fetch's floor and anchor (fetchFloor).
// staged is the stage directory the base was taken from, "" when the base is
// the snapshot's own; unstagedSince is then where the fetch starts without
// the stage, which a failed adoption names (failedAdoption).
type tableResume struct {
	basePath      string
	snapshotTime  time.Time
	bmeta         baseline.DumpMetadata
	prev          *tableDelta
	fetchSince    time.Time
	anchorMeta    baseline.DumpMetadata
	staged        string
	unstagedSince time.Time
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
	r.fetchSince, r.anchorMeta = fetchFloor(r.snapshotTime, r.bmeta, r.prev)
	// Not under AllowGaps: the window from pair N is read again from the
	// index, and a gap accepted there would drop events the chain holds,
	// which the refresh without the stage keeps.
	if cfg.StagedRoot != "" && !overridden && !cfg.AllowGaps && bmeta.LSN == 0 && bmeta.PGRelation == "" {
		if a := adoptStagedBase(ctx, cfg, schema, table, basePath, bmeta, prev); a != nil {
			r.unstagedSince = r.fetchSince
			// The five together: a base taken without its own anchor, or with
			// the old chain still beside it, folds a window twice or not at all.
			r.basePath, r.bmeta, r.snapshotTime, r.prev, r.staged = a.path, a.meta, a.meta.SnapshotTimestamp, nil, a.dir
			r.fetchSince, r.anchorMeta = fetchFloor(r.snapshotTime, r.bmeta, r.prev)
		}
	}
	return r, nil
}

// failedAdoption is the error a table's run returns when it fails after
// taking its base from a stage (res.staged): err, naming the stage and where
// the window was read from with and without it, so a refusal the adoption
// caused (a gap in the hours read again, say) is not read as one the table
// has anyway. The stage is removed with a Warn naming err: the next refresh
// folds the table exactly as it would without the stage, instead of
// failing the same way until rewriteMaxLag. A run that was stopped
// (canceled, or past its deadline, by err or by ctx: a driver that fails on
// a closed connection does not always say why) is no finding on the stage,
// which is kept. err as it is when nil or when no stage was taken.
//
// A stage therefore outlives an adoption only when the process ends between
// carrying B' and publishing, with no error returned: the next refresh then
// takes it again.
func failedAdoption(ctx context.Context, err error, res tableResume, schema, table string) error {
	if err == nil || res.staged == "" {
		return err
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w (the table's base was taken from the staged rewrite %s, which is kept: the run was stopped, not refused)",
			err, res.staged)
	}
	removeStage(res.staged, schema, table, slog.LevelWarn,
		"staged rewrite removed: the refresh that adopted it failed, and the next refresh folds the table as it would without it",
		err.Error())
	chainStart, seq, _ := parseStageDirName(filepath.Base(res.staged))
	return &StagedAdoptionError{
		Schema: schema, Table: table, ChainStart: chainStart, Seq: seq,
		Err: fmt.Errorf("%w (this refresh took the table's base from the staged rewrite %s and read the changes from %s, "+
			"where the refresh without it reads them from %s; the stage is removed, so the next refresh runs without it)",
			err, res.staged, res.fetchSince.UTC().Format(time.RFC3339), res.unstagedSince.UTC().Format(time.RFC3339)),
	}
}

// guardAdoption is deferred by a table's run once it took its base from a
// stage: it turns the run's error into failedAdoption's, and a panic as well,
// which would otherwise leave the stage in place for the next refresh to take
// and fail on the same way. The panic goes on (recoverTableFold logs its
// stack and fails the table), carrying the StagedAdoptionError.
func guardAdoption(ctx context.Context, retErr *error, res tableResume, schema, table string) {
	if r := recover(); r != nil {
		panic(failedAdoption(ctx, fmt.Errorf("internal error: %v", r), res, schema, table))
	}
	*retErr = failedAdoption(ctx, *retErr, res, schema, table)
}

// StagedAdoptionError is a table's failure in a refresh that took its base
// from a staged rewrite, which failedAdoption removed: the stage of chain
// ChainStart at pair Seq. A job that stages rewrites reads it (errors.As) so
// it does not stage the same chain at the same pair again, which the next
// refresh would take and fail on the same way. Err is the failure, with the
// stage and the two read windows named.
type StagedAdoptionError struct {
	Schema, Table string
	ChainStart    time.Time
	Seq           int
	Err           error
}

func (e *StagedAdoptionError) Error() string { return e.Err.Error() }
func (e *StagedAdoptionError) Unwrap() error { return e.Err }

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
//  4. pair N is no older than the lag bound (cfg.RewriteMaxLag, or
//     rewriteMaxLag when zero) at cfg.At, and not after it.
//
// A stage proven unusable (a check that compares and differs, a _SUCCESS, a
// sidecar or a B' that is not there, a sidecar that does not parse) is
// removed with a Warn naming why: nothing makes it pass later. A stage that
// could not be read (any other error from the filesystem, or the run
// stopped) is kept with a Warn naming the error (an Info when the run was
// stopped), and looked at again by the next refresh; rewriteMaxLag ends it
// if it never reads (see rewriteMaxLag for how its age is told). A stage of another
// chain, or of a pair the chain does not hold, is removed, at Info when it is
// the one the table's base was taken from (the refresh after an adoption: its
// chain starts at the stage's pair, so the stage is of another chain by
// then). The stage adopted is NOT removed: it goes once the snapshot that
// took it is published, which is the next refresh's finding above, or when
// the refresh that took it fails (failedAdoption). Stages of the same chain
// at an earlier pair are removed at Info once a later one is adopted.
func adoptStagedBase(ctx context.Context, cfg FullTableConfig, schema, table, basePath string, bmeta baseline.DumpMetadata, prev *tableDelta) *stagedBase {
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
		info, why := otherLineage(st, prev, baseInfo, bmeta, chain)
		discardStage(st.dir, schema, table, why, info)
	}
	if pick == nil {
		return nil
	}
	a, why, keep := checkStage(ctx, cfg, schema, table, *pick, bmeta, baseInfo, prev)
	if a == nil {
		if keep && ctx.Err() != nil {
			slog.Info("staged rewrite kept: the run was stopped while it was checked",
				"schema", schema, "table", table, "stage", pick.dir, "reason", why)
		} else if keep {
			slog.Warn("staged rewrite kept, not adopted: it could not be read; the table is folded as it would be without it, and the next refresh looks again",
				"schema", schema, "table", table, "stage", pick.dir, "reason", why)
		} else {
			discardStage(pick.dir, schema, table, why, false)
		}
		return nil
	}
	for _, st := range stages {
		if ofChain(st) && st.seq < pick.seq {
			discardStage(st.dir, schema, table, fmt.Sprintf("a stage of the same chain at pair %d is taken instead", pick.seq), true)
		}
	}
	return a
}

// readSidecar reads a stage's sidecar. bad is set when the stage is proven
// unusable by it (the sidecar is not there, or does not parse); any other
// error is a read that may work later.
func readSidecar(dir string) (s StagedRewrite, bad bool, err error) {
	b, err := stageReadFile(filepath.Join(dir, StagedMarkerFile))
	if err != nil {
		return s, errors.Is(err, fs.ErrNotExist), err
	}
	s, err = decodeStagedRewrite(dir, b)
	return s, err != nil, err
}

// otherLineage says why a stage that is not of the table's current chain and
// pairs is removed, and whether that is the ordinary end of an adopted stage
// (info) rather than a stage that was never taken. Its name alone decides
// that it goes; what it holds decides only how that is said.
func otherLineage(st stageEntry, prev *tableDelta, baseInfo os.FileInfo, bmeta baseline.DumpMetadata, chain bool) (info bool, why string) {
	unread := ""
	if _, err := stageStat(filepath.Join(st.dir, baseline.SuccessMarker)); err == nil {
		s, _, err := readSidecar(st.dir)
		switch {
		case err != nil:
			unread = "; its sidecar cannot be read to tell whether it was adopted (" + err.Error() + ")"
		case s.File != "":
			bPath := filepath.Join(st.dir, s.File)
			// Taken by an earlier refresh: the table's base is B' (linked, or
			// copied with the same size and a chain that starts at pair N),
			// or a rewrite folded from B' (its footer names B' as its source).
			if bi, err := stageStat(bPath); err == nil && os.SameFile(bi, baseInfo) {
				return true, "it was adopted: the table's base is its file"
			}
			if chain && prev.Meta.DeltaChainStart.Equal(s.SnapshotTimestamp) && baseInfo.Size() == s.Size {
				return true, "it was adopted: the table's chain starts at its pair and its base is its size"
			}
			if bmeta.DerivedFromPath == bPath {
				return true, "it was adopted: the table's base was folded from its file"
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		unread = "; its _SUCCESS cannot be read to tell whether it was adopted (" + err.Error() + ")"
	}
	switch {
	case !chain:
		return false, "the table has no chain of deltas beside it now" + unread
	case st.start.Before(prev.Meta.DeltaChainStart):
		return false, fmt.Sprintf("the chain it was built for was ended while the stage was built: it is of another chain (it starts at %s; the table's chain starts at %s)%s",
			st.start.UTC().Format(time.RFC3339), prev.Meta.DeltaChainStart.UTC().Format(time.RFC3339), unread)
	case !st.start.Equal(prev.Meta.DeltaChainStart):
		return false, fmt.Sprintf("it is of another chain (it starts at %s, after the table's chain, which starts at %s)%s",
			st.start.UTC().Format(time.RFC3339), prev.Meta.DeltaChainStart.UTC().Format(time.RFC3339), unread)
	default:
		return false, fmt.Sprintf("it names pair %d, and the table's chain ends at pair %d%s", st.seq, prev.Meta.DeltaSeq, unread)
	}
}

// checkStage runs the checks adoptStagedBase lists on the stage of the
// current chain it picked, cheapest first. why is set when the stage is not
// taken, and keep with it when that is because something could not be read
// (or the run stopped), not because the stage is proven unusable.
//
// The bytes are checked before the footer of B' is read: once its CRC-32C is
// the sidecar's, B' is the file StageRewrite wrote and checked, so a footer
// that then does not read is a read that failed, and a footer that reads and
// differs from the sidecar is a sidecar that was changed.
func checkStage(ctx context.Context, cfg FullTableConfig, schema, table string, st stageEntry, bmeta baseline.DumpMetadata,
	baseInfo os.FileInfo, prev *tableDelta) (_ *stagedBase, why string, keep bool) {
	if _, err := stageStat(filepath.Join(st.dir, baseline.SuccessMarker)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// A stage is renamed into place finished, so this name was never one
			// a stage left (or it was damaged since): nothing will finish it.
			return nil, "it is not finished (" + err.Error() + ")", false
		}
		return unreadableStage(cfg, st, "its _SUCCESS cannot be read ("+err.Error()+")")
	}
	s, bad, err := readSidecar(st.dir)
	if err != nil {
		if bad {
			return nil, "its sidecar cannot be read (" + err.Error() + ")", false
		}
		return unreadableStage(cfg, st, "its sidecar cannot be read ("+err.Error()+")")
	}
	want := filepath.Join(schema, table+".parquet")
	switch {
	case s.Schema != schema || s.Table != table:
		return nil, fmt.Sprintf("its sidecar names table %s.%s", s.Schema, s.Table), false
	case s.File != want:
		return nil, fmt.Sprintf("its sidecar names file %q, not %q", s.File, want), false
	}
	// 3. Lineage.
	switch {
	case !s.ChainStart.Equal(prev.Meta.DeltaChainStart) || s.Seq != st.seq:
		return nil, fmt.Sprintf("its sidecar names chain %s pair %d, and its directory chain %s pair %d",
			s.ChainStart.UTC().Format(time.RFC3339), s.Seq, st.start.UTC().Format(time.RFC3339), st.seq), false
	case s.BaseAnchor != baseAnchorString(bmeta) || s.BaseSize != baseInfo.Size():
		return nil, fmt.Sprintf("it was folded from another base (anchor %s, %d bytes; the table's base is %s, %d bytes)",
			s.BaseAnchor, s.BaseSize, baseAnchorString(bmeta), baseInfo.Size()), false
	}
	// 4. Lag, from the sidecar alone: ahead of every read that can keep the
	// stage (the chain's pair, B'), so a stage that never reads is still
	// removed once its pair is past the bound.
	bound := rewriteLagBound(cfg.RewriteMaxLag)
	if lag, past := pairPastLag(cfg.At, s.SnapshotTimestamp, bound); lag < 0 || past {
		return nil, fmt.Sprintf("its pair was written at %s, %s from this refresh's %s (at most %s before it is taken)",
			s.SnapshotTimestamp.UTC().Format(time.RFC3339), lag.Round(time.Second), cfg.At.UTC().Format(time.RFC3339), bound), false
	}
	if why, keep := chainHoldsPair(prev, s); why != "" {
		return nil, why, keep
	}
	// A chain whose pair N still names the full read's own place (its
	// windows were empty) holds nothing B' could save, and the refresh
	// without the stage resumes from the read itself, which is what decides
	// reading the window by id or waiting for capture to pass the read
	// (#3497, resumesFromFullRead). B' is a fold's file and would end that.
	if pairAtFullRead(bmeta, baseline.DumpMetadata{BinlogFile: s.BinlogFile, BinlogPos: s.BinlogPos, CutEventID: s.CutEventID, EventMark: s.EventMark}) {
		return nil, "its pair is still the full read's own place, so there is nothing to save and the refresh resumes from the read", false
	}
	// 1 and 2. The file is the sidecar's: its size, then its bytes.
	path := filepath.Join(st.dir, s.File)
	fi, err := stageStat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, "its file is not there (" + err.Error() + ")", false
		}
		return nil, "its file cannot be read (" + err.Error() + ")", true
	}
	if fi.Size() != s.Size {
		return nil, fmt.Sprintf("its file holds %d bytes, and its sidecar says %d", fi.Size(), s.Size), false
	}
	sum, err := stageCRC32C(ctx, path)
	if err != nil {
		return nil, "its file cannot be checksummed (" + err.Error() + ")", true
	}
	if sum != s.CRC32C {
		return nil, fmt.Sprintf("its file's CRC-32C is %s, and its sidecar says %s", sum, s.CRC32C), false
	}
	// The CREATE TABLE and the source flavor are not compared here: B' of
	// this lineage was folded from this base (anchor and size above), and the
	// CRC above says its bytes are the ones written then. PlanRewrite refuses
	// a PostgreSQL base, and the stage copies the base's CREATE TABLE.
	meta, err := stageFooter(path)
	if err != nil {
		return nil, "its file's footer cannot be read (" + err.Error() + ")", true
	}
	if err := compareStagedFooter(meta, &s); err != nil {
		return nil, err.Error(), false
	}
	return &stagedBase{dir: st.dir, path: path, meta: meta}, "", false
}

// unreadableStage is checkStage's answer for a stage whose _SUCCESS or
// sidecar could not be read, before its pair's time is known: kept, unless
// the stage directory itself is older than the lag bound at cfg.At (its pair
// is older still: a stage is written after its pair), when it is removed.
// A directory whose age cannot be read either is kept: nothing is known of
// it, and the next refresh asks again.
func unreadableStage(cfg FullTableConfig, st stageEntry, why string) (*stagedBase, string, bool) {
	fi, err := stageStat(st.dir)
	if err != nil {
		return nil, why + "; its directory's age cannot be read either (" + err.Error() + ")", true
	}
	if age, past := pairPastLag(cfg.At, fi.ModTime(), rewriteLagBound(cfg.RewriteMaxLag)); past {
		return nil, fmt.Sprintf("%s, and it was written %s before this refresh (at most %s before it is taken)",
			why, age.Round(time.Second), rewriteLagBound(cfg.RewriteMaxLag)), false
	}
	return nil, why, true
}

// stageCRC32C is baselineintegrity.CRC32CFile (CRC-32C, Castagnoli, as eight
// lowercase hex digits) read stageCRCChunk at a time, so a run stopped while
// it reads a large B' stops here too.
func stageCRC32C(ctx context.Context, path string) (string, error) {
	f, err := stageOpen(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	buf := make([]byte, stageCRCChunk)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, err := f.Read(buf)
		h.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			return fmt.Sprintf("%08x", h.Sum32()), nil
		}
		if err != nil {
			return "", err
		}
	}
}

// chainHoldsPair says why the table's chain does not hold the stage's pair N,
// "" when it does: a pair or a range pair of the chain spans N, and a file
// of the same shape as the one staged records the stage's anchor. keep is
// set when that pair of the table's own chain could not be read: no finding
// on the stage.
func chainHoldsPair(prev *tableDelta, s StagedRewrite) (why string, keep bool) {
	for _, f := range prev.Chain.Files {
		if f.SeqLo > s.Seq || s.Seq > f.Seq {
			continue
		}
		if f.Seq != s.Seq || f.SeqLo != s.SeqLo {
			// N inside a range pair (a minor compaction folded it in): B' is
			// still the chain's state at N, and the window from N's anchor is
			// read from the index, not from this file.
			return "", false
		}
		m, err := stageFooter(f.Upserts)
		if err != nil {
			return fmt.Sprintf("the chain's pair %d cannot be read to compare with the stage (%v)", f.Seq, err), true
		}
		if m.BinlogFile != s.BinlogFile || m.BinlogPos != s.BinlogPos || m.LastEventID != s.LastEventID ||
			m.CutEventID != s.CutEventID || !m.SnapshotTimestamp.Equal(s.SnapshotTimestamp) {
			return fmt.Sprintf("the chain's pair %d records %s:%d at %s, and the stage %s:%d at %s", f.Seq,
				m.BinlogFile, m.BinlogPos, m.SnapshotTimestamp.UTC().Format(time.RFC3339),
				s.BinlogFile, s.BinlogPos, s.SnapshotTimestamp.UTC().Format(time.RFC3339)), false
		}
		return "", false
	}
	return fmt.Sprintf("the table's chain holds no pair %d", s.Seq), false
}

// discardStage removes a stage the refresh does not take, saying why.
func discardStage(dir, schema, table, why string, info bool) {
	level := slog.LevelWarn
	msg := "staged rewrite removed, not adopted: the table is folded as it would be without it"
	if info {
		level = slog.LevelInfo
		msg = "staged rewrite removed"
	}
	removeStage(dir, schema, table, level, msg, why)
}

// removeStage removes a stage and then says so at level with msg, or says at
// Warn that it could not, and why it was being removed.
func removeStage(dir, schema, table string, level slog.Level, msg, why string) {
	if err := stageRemoveAll(dir); err != nil {
		slog.Warn("could not remove a staged rewrite; the next refresh tries again",
			"schema", schema, "table", table, "stage", dir, "reason", why, "error", err)
		return
	}
	slog.Log(context.Background(), level, msg, "schema", schema, "table", table, "stage", dir, "reason", why)
}

// decodeStagedRewrite parses a stage's sidecar, read from dir.
func decodeStagedRewrite(dir string, b []byte) (StagedRewrite, error) {
	var s StagedRewrite
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("read %s: %w", filepath.Join(dir, StagedMarkerFile), err)
	}
	return s, nil
}

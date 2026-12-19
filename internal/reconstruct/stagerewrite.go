package reconstruct

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The stage builder of #3681, step 2.
//
// A table whose chain of deltas passed its size line is rewritten in the
// refresh today: base plus every pair, read and written whole, while every
// other table of the server waits for that refresh. The stage builder does
// the same fold OUTSIDE the refresh, at the cut of the chain's newest pair N:
// it writes B', a table file that holds exactly what base + pairs 0..N hold,
// stamped as if it had been written at pair N. A later refresh can then take
// B' as the table's base with no chain and fetch from pair N's position
// (step 3); nothing does yet.
//
// Two calls, so the chain is read once and held: PlanRewrite reads the base,
// its chain and the reasons the chain may not be staged, and pins the pair
// files it found; StageRewrite folds exactly those files. A pair written
// beside the base after the plan is not in B'.
//
// B' is offered only after it is compared with the chain it came from
// (CompareTableStates, over the pinned files): a writer that drops, repeats or
// changes a row produces a file that parses, and nothing downstream reads a
// table against its old chain again. On a mismatch, or any error, the stage
// directory is removed and the error says why.

// ErrRewriteRefused is wrapped by PlanRewrite's refusals: the table cannot be
// staged, and the reason is in the message. A refused table is rewritten in
// the refresh, as it is today.
var ErrRewriteRefused = errors.New("the table's rewrite cannot be staged")

// ErrRewriteStaged is StageRewrite's answer when a finished stage of the same
// chain and pair is already there (another job finished first). Nothing was
// left behind by this call.
var ErrRewriteStaged = errors.New("a stage of this chain at this pair is already there")

// ErrRewriteMismatch is wrapped by StageRewrite's integrity findings: the
// rewritten file does not hold what its chain holds, or its row count is not
// the one the chain's newest pair or the writer records. Not a passing
// failure: staging the same chain at the same pair again reads the same files
// and finds the same thing, so a job does not retry it.
var ErrRewriteMismatch = errors.New("integrity finding")

// StagedMarkerFile is the sidecar a finished stage carries beside B'.
const StagedMarkerFile = "_STAGED.json"

// RewritePlanInput is what PlanRewrite needs about one table.
type RewritePlanInput struct {
	Schema, Table string
	// BasePath is the table file in the newest snapshot, with its chain
	// beside it.
	BasePath string
	// PKCols is the table's primary key as the index's schema snapshot gives
	// it (what a refresh folds with): the merge joins keys by their type.
	PKCols []metadata.ColumnMeta
	// At is the instant the chain's age is judged at; zero is now. It decides
	// a refusal and is never stamped on anything.
	At time.Time
	// ChainStartFloor is FullTableConfig.ChainStartFloor: a chain that starts
	// at or before it is ended in the refresh, so it is not staged. Zero: no
	// such rule.
	ChainStartFloor time.Time
	// MaxLag is FullTableConfig.RewriteMaxLag: a chain whose newest pair was
	// written longer than this before At is refused, because the stage would
	// be older than the adoption accepts before it is even finished (a quiet
	// table: a window with no change writes no pair). Zero:
	// DefaultRewriteMaxLag.
	MaxLag time.Duration
	// MaxChainUpserts, MaxResolvedChainUpserts and ChainResolved are the
	// FullTableConfig fields of the same names, the refresh's upserts line
	// and the line of a table read through its resolved pair. They decide
	// RewritePlan.Due and RewritePlan.UpsertsLine exactly as the refresh
	// chooses its line (chainUpsertsLine).
	MaxChainUpserts         int64
	MaxResolvedChainUpserts int64
	ChainResolved           func(basePath string, chain *baseline.TableDeltaChain) bool
}

// RewritePlan is a table's base and its chain, read once and pinned.
type RewritePlan struct {
	Schema, Table string
	BasePath      string
	BaseMeta      baseline.DumpMetadata
	BaseSize      int64
	PKCols        []metadata.ColumnMeta
	// Due is why the chain is due for a rewrite outside the refresh:
	// RewriteDue at RewriteTriggerFraction over the chain, the base and
	// UpsertsLine. Empty: not due yet, and a job leaves the table alone. A
	// plan is made whether or not the chain is due; the refusals are only
	// about whether a stage could be made and used.
	Due string
	// UpsertsLine is the upserts line the refresh applies to this table, and
	// LineResolved whether it is the resolved pair's line
	// (MaxResolvedChainUpserts).
	UpsertsLine  int64
	LineResolved bool
	// delta is the chain as PlanRewrite listed it: its Files are the only
	// pair files StageRewrite reads, and its Meta is pair N's footer.
	delta *tableDelta
}

// Seq is the sequence of the chain's newest pair (N) the plan pins.
func (p *RewritePlan) Seq() int { return p.delta.Meta.DeltaSeq }

// ChainStart is the start of the pinned chain.
func (p *RewritePlan) ChainStart() time.Time { return p.delta.Meta.DeltaChainStart }

func refuseRewrite(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrRewriteRefused, fmt.Sprintf(format, args...))
}

// PlanRewrite reads the table file at in.BasePath and the chain beside it and
// says whether the chain can be staged. A refusal wraps ErrRewriteRefused; an
// error that does not is "could not look".
//
// Refused: a base on S3, a PostgreSQL base, a table with no key or no
// CREATE TABLE on its file, a base that stores a binary column as text, no
// usable chain (none, set aside, or the older one-pair layout), and every
// other reason a chain must end that is not about its size
// (chainHardReason). Refused too, because the stage could never be adopted:
// a base under RewriteMinBase, a chain whose newest pair still names the full
// read the base is, a newest pair older than MaxLag at At, and a chain
// already past the refresh's own size lines (RewriteDue at 1), which the
// next refresh rewrites in line before a stage could be adopted. Below those
// lines the size rules never refuse: they are what a stage is for, and the
// plan says through Due whether the chain is past RewriteTriggerFraction of
// them.
func PlanRewrite(ctx context.Context, in RewritePlanInput) (*RewritePlan, error) {
	if strings.HasPrefix(in.BasePath, "s3://") {
		return nil, refuseRewrite("the table's file is read from S3")
	}
	if len(in.PKCols) == 0 {
		return nil, refuseRewrite("the table has no primary key")
	}
	fi, err := os.Stat(in.BasePath)
	if err != nil {
		return nil, fmt.Errorf("size %s: %w", in.BasePath, err)
	}
	// First, before any read: most tables are under it, and a job asks
	// every table at every refresh.
	if fi.Size() < RewriteMinBase {
		return nil, refuseRewrite("the table's file holds %d bytes, under the %d a rewrite is staged for; the refresh rewrites it",
			fi.Size(), RewriteMinBase)
	}
	bmeta, err := baseline.ReadParquetMetadata(in.BasePath)
	if err != nil {
		return nil, fmt.Errorf("read the footer of %s: %w", in.BasePath, err)
	}
	if bmeta.LSN != 0 || bmeta.PGRelation != "" {
		return nil, refuseRewrite("the table's file is a PostgreSQL server's")
	}
	if bmeta.CreateTableSQL == "" {
		return nil, refuseRewrite("the table's file records no CREATE TABLE")
	}
	cols, err := baseline.ParseSchemaText(bmeta.CreateTableSQL)
	if err != nil {
		return nil, refuseRewrite("the CREATE TABLE the table's file records cannot be read (%v)", err)
	}
	// The same check a refresh makes before it extends a chain: a base that
	// stores a binary column as text is rewritten in the refresh, which
	// decodes it.
	mixed, err := baseline.BinaryColumnsStoredAsText(in.BasePath, cols)
	if err != nil {
		return nil, fmt.Errorf("read the column types of %s: %w", in.BasePath, err)
	}
	if len(mixed) > 0 {
		return nil, refuseRewrite("the table's file stores column(s) %s as text", strings.Join(mixed, ", "))
	}
	d, why, err := readTableDeltaReason(ctx, in.BasePath, bmeta)
	if err != nil {
		return nil, fmt.Errorf("read the chain beside %s: %w", in.BasePath, err)
	}
	at := in.At
	if at.IsZero() {
		at = time.Now()
	}
	hasAnchor := bmeta.BinlogFile != "" && bmeta.BinlogPos > 0
	if d != nil {
		hasAnchor = d.Meta.BinlogFile != "" && d.Meta.BinlogPos > 0
	}
	// newStart is zero: no chain is started here, so the rule about where a
	// new one would start does not apply.
	if r := chainHardReason(d, nil, at, hasAnchor, reservedDeltaColumn(cols), in.ChainStartFloor, time.Time{}); r != "" {
		return nil, refuseRewrite("%s", r)
	}
	switch {
	case why != "":
		return nil, refuseRewrite("the chain beside the table is set aside: %s", why)
	case d == nil:
		return nil, refuseRewrite("the table has no chain of deltas beside it")
	case len(d.Chain.Files) == 0:
		return nil, refuseRewrite("the chain beside the table has no pairs")
	}
	// Stages that would be born dead: the adoption refuses both (checkStage),
	// through the same functions.
	if pairAtFullRead(bmeta, d.Meta) {
		return nil, refuseRewrite("the chain's newest pair is still the full read's own place: it holds no change, and the refresh resumes from the read")
	}
	bound := rewriteLagBound(in.MaxLag)
	if lag, past := pairPastLag(at, d.Meta.SnapshotTimestamp, bound); past {
		return nil, refuseRewrite("the chain's newest pair was written at %s, %s before %s, and a stage is adopted only within %s of its pair",
			d.Meta.SnapshotTimestamp.UTC().Format(time.RFC3339), lag.Round(time.Second), at.UTC().Format(time.RFC3339), bound)
	}
	line, resolved := upsertsLineFor(in.MaxChainUpserts, in.MaxResolvedChainUpserts, in.ChainResolved, in.BasePath, d)
	size := sizeOfChain(d, fi.Size(), line)
	// A chain already past the refresh's own line is rewritten in line by the
	// next refresh, which ends this chain: a stage of it would be thrown away
	// for being of another chain, after minutes of work beside that rewrite.
	if r := RewriteDue(size, 1); r != "" {
		return nil, refuseRewrite("the next refresh rewrites the table itself: %s", r)
	}
	return &RewritePlan{
		Schema: in.Schema, Table: in.Table, BasePath: in.BasePath,
		BaseMeta: bmeta, BaseSize: fi.Size(), PKCols: in.PKCols, delta: d,
		Due:         RewriteDue(size, RewriteTriggerFraction),
		UpsertsLine: line, LineResolved: resolved,
	}, nil
}

// StageConfig is where and how StageRewrite works.
type StageConfig struct {
	// Root is the staging root: a stage goes to
	// <Root>/<schema>/<table>/<chain start>-<seq N>/.
	Root         string
	DuckDBTuning duckdbutil.Tuning
	// SpaceCheck is FullTableConfig.SpaceCheck: asked once, before anything
	// is written, for about twice the base plus its chain on the staging
	// filesystem (the base with its chain applied, then B'). Nil: no check.
	SpaceCheck func(dir string, need int64) error
}

// StagedRewrite is the sidecar a finished stage carries (StagedMarkerFile):
// the lineage a refresh checks before it takes B' (the chain start, base
// anchor and base size of the chain B' was folded from), what pair N said,
// and what B' is.
type StagedRewrite struct {
	Schema     string    `json:"schema"`
	Table      string    `json:"table"`
	BasePath   string    `json:"base_path"`
	BaseAnchor string    `json:"base_anchor"`
	BaseSize   int64     `json:"base_size"`
	ChainStart time.Time `json:"chain_start"`
	// Seq and SeqLo are pair N's: SeqLo < Seq when pair N is a range pair.
	Seq   int `json:"seq"`
	SeqLo int `json:"seq_lo"`
	// PairUpserts is pair N's upserts file as the plan listed it. Only its
	// base name is part of the lineage: a quiet refresh carries the same
	// chain into every new snapshot, so the directory changes and the pair
	// does not.
	PairUpserts       string    `json:"pair_upserts"`
	BinlogFile        string    `json:"binlog_file"`
	BinlogPos         int64     `json:"binlog_pos"`
	EventMark         string    `json:"event_mark,omitempty"`
	CutEventID        uint64    `json:"cut_event_id,omitempty"`
	LastEventID       uint64    `json:"last_event_id,omitempty"`
	SnapshotTimestamp time.Time `json:"snapshot_timestamp"`
	// DeltaRows is pair N's row count, -1 when it carries none.
	DeltaRows int64 `json:"delta_rows"`
	// RowCountChecked says the rewritten file's row count was checked against pair N's: false
	// when pair N carries none (written by a build before the count), and
	// the comparison with the chain was then the only check of the rows.
	RowCountChecked bool `json:"row_count_checked"`
	// File is B', relative to the stage directory.
	File string `json:"file"`
	Size int64  `json:"size"`
	// CRC32C is the rewritten file's CRC-32C as the snapshot manifest spells it
	// (baselineintegrity.CRC32CFile: 8 lowercase hex digits).
	CRC32C string `json:"crc32c"`
	// KeyIndex is what became of the key index of B': "written" (bound to B'),
	// "not_applicable" (the table's key is not one the index holds, such as a
	// non-integer key), "skipped" (a decision of the moment, such as too
	// little disk; KeyIndexReason says which) or "not_written" (the build
	// failed; the log says why). Only "written" leaves an index in the stage.
	KeyIndex       string       `json:"key_index"`
	KeyIndexReason string       `json:"key_index_reason,omitempty"`
	Rows           int64        `json:"rows"`
	Verdict        StateVerdict `json:"verdict"`
	Finished       time.Time    `json:"finished_at"`
}

// Test seams. Production never reassigns them.
var (
	// stageAfterWrite runs on B' and the writer's report once the writer has
	// closed it: a test damages either here to show the checks refuse it.
	stageAfterWrite = func(path string, rep *TableReport) error { return nil }
	// stageBeforeCompare runs on the stage's working directory right before
	// the comparison.
	stageBeforeCompare = func(dir string) {}
	// stageLostRename runs when another call's stage took the final name
	// between this call's first look and its rename.
	stageLostRename = func() {}
	// stageBeforeCleanup runs before the materialized copy is removed: a
	// test makes the removal fail here.
	stageBeforeCleanup = func(materialized string) {}
)

// StageDir is the directory a finished stage of plan goes to under root.
//
// The contract with the refresh that takes a stage (step 3): it adopts only
// a directory named by StageDir for the table's current chain (it lists the
// table's staging directory to clean it, and takes only a name that is
// exactly stageDirName of that chain and a pair it holds), only with baseline.SuccessMarker present and the sidecar
// readable, and it checks the size and CRC-32C of B' against the sidecar before
// it links B' into a snapshot: the snapshot's manifest certifies whatever
// bytes it is given, and B' shares no inode with an earlier snapshot. A stage
// of the right lineage whose B' was damaged after it finished still answers
// ErrRewriteStaged here, so a stage that fails the size or CRC check at
// adoption is removed by step 3 (with a Warn). The same check covers the one
// finished stage this code can leave that is not durable: a rename whose
// directory sync failed and whose removal failed too.
func StageDir(root string, plan *RewritePlan) string {
	return filepath.Join(root, plan.Schema, plan.Table, stageDirName(plan.ChainStart(), plan.Seq()))
}

// StageRewrite folds the plan's base and pinned chain into B', compares the
// two, and returns the finished stage directory, which holds
// <schema>/<table>.parquet, StagedMarkerFile and baseline.SuccessMarker, and
// the key index of B' when one was written (the sidecar's KeyIndex says).
//
// The work is done in a locked working directory beside the final one (same
// filesystem), made by newWorkDir in <Root>/<schema>/<table>/, and renamed
// into place once B', the sidecar and _SUCCESS are written and synced in it,
// so a directory under the final name is always finished. What a killed
// process leaves is that working directory, still under
// <Root>/<schema>/<table>/: SweepDeadWorkDirs looks only in the system's
// temporary directory, and sweepWorkDirs lists one directory level, so the
// job that calls this (step 4) sweeps each <Root>/<schema>/<table>/ with it.
//
// Two calls over the same chain and pair both fold; the first rename wins
// and the second returns ErrRewriteStaged and removes its own work. A
// finished stage under the same name that is NOT of this chain (its sidecar
// names another lineage) is an error and is left in place: this plan may be
// the stale one. An unfinished directory under the name is removed.
func StageRewrite(ctx context.Context, plan *RewritePlan, cfg StageConfig) (string, error) {
	if plan == nil || plan.delta == nil {
		return "", errors.New("stage a rewrite: no plan")
	}
	if cfg.Root == "" {
		return "", errors.New("stage a rewrite: no staging root")
	}
	final := StageDir(cfg.Root, plan)
	if done, err := existingStage(final, plan, true); err != nil {
		return "", err
	} else if done {
		return "", fmt.Errorf("%w: %s", ErrRewriteStaged, final)
	}
	parent := filepath.Dir(final)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", fmt.Errorf("stage a rewrite: %w", err)
	}
	if cfg.SpaceCheck != nil {
		if err := cfg.SpaceCheck(parent, 2*plan.BaseSize+plan.delta.PairSize); err != nil {
			return "", fmt.Errorf("stage the rewrite of %s.%s: %w", plan.Schema, plan.Table, err)
		}
	}
	work, err := newWorkDir(parent, workDirCompact)
	if err != nil {
		return "", fmt.Errorf("stage a rewrite: %w", err)
	}
	removeWork := func() {
		if err := work.remove(); err != nil {
			slog.Warn("could not remove the working directory of a rewrite stage; it takes disk until the staging root is swept",
				"schema", plan.Schema, "table", plan.Table, "dir", work.path, "error", err)
		}
	}
	if _, err := stageInto(ctx, plan, cfg, work.path); err != nil {
		removeWork()
		return "", fmt.Errorf("stage the rewrite of %s.%s at pair %d: %w", plan.Schema, plan.Table, plan.Seq(), err)
	}
	if err := os.Rename(work.path, final); err != nil {
		removeWork()
		// Another call of the same chain may have moved its stage there
		// first. Asked without removing: what is there now is not this
		// call's to clean up.
		done, ferr := existingStage(final, plan, false)
		if ferr == nil && done {
			stageLostRename()
			return "", fmt.Errorf("%w: %s", ErrRewriteStaged, final)
		}
		return "", fmt.Errorf("stage the rewrite of %s.%s: move the stage into place: %w",
			plan.Schema, plan.Table, errors.Join(err, ferr))
	}
	// The rename is made durable before the stage is called finished.
	if err := fsyncFile(parent); err != nil {
		removeWork()
		// Not durable, so not offered.
		if rerr := os.RemoveAll(final); rerr != nil {
			slog.Warn("could not remove a rewrite stage whose directory could not be synced", "dir", final, "error", rerr)
		}
		return "", fmt.Errorf("stage the rewrite of %s.%s: sync the staging directory: %w", plan.Schema, plan.Table, err)
	}
	// The path is gone from under the lock: remove() removes nothing and
	// lets go of the lock.
	removeWork()
	return final, nil
}

// stageLineage is what names a stage's chain and pair: the fields a sidecar
// must match for a stage under StageDir's name to be the plan's.
type stageLineage struct {
	ChainStart              time.Time
	BaseAnchor              string
	BaseSize                int64
	Seq, SeqLo              int
	PairName, BinlogFile    string
	BinlogPos               int64
	LastEventID, CutEventID uint64
}

func planLineage(plan *RewritePlan) stageLineage {
	d, last := plan.delta, plan.delta.Chain.Last()
	return stageLineage{
		ChainStart: d.Meta.DeltaChainStart.UTC(), BaseAnchor: baseAnchorString(plan.BaseMeta), BaseSize: plan.BaseSize,
		Seq: last.Seq, SeqLo: last.SeqLo, PairName: filepath.Base(last.Upserts), BinlogFile: d.Meta.BinlogFile,
		BinlogPos: d.Meta.BinlogPos, LastEventID: d.Meta.LastEventID, CutEventID: d.Meta.CutEventID,
	}
}

func (s StagedRewrite) lineage() stageLineage {
	return stageLineage{
		ChainStart: s.ChainStart.UTC(), BaseAnchor: s.BaseAnchor, BaseSize: s.BaseSize, Seq: s.Seq, SeqLo: s.SeqLo,
		PairName: filepath.Base(s.PairUpserts), BinlogFile: s.BinlogFile, BinlogPos: s.BinlogPos,
		LastEventID: s.LastEventID, CutEventID: s.CutEventID,
	}
}

// ReadStagedRewrite reads the sidecar of the stage in dir.
func ReadStagedRewrite(dir string) (StagedRewrite, error) {
	b, err := os.ReadFile(filepath.Join(dir, StagedMarkerFile))
	if err != nil {
		return StagedRewrite{}, err
	}
	return decodeStagedRewrite(dir, b)
}

// existingStage says whether dir already holds a finished stage of plan.
//
//   - Nothing there: false.
//   - No _SUCCESS: not a directory this code leaves (it renames only finished
//     work); removed when clean is set, and false.
//   - Finished, of this chain and pair: true.
//   - Finished, of another lineage under the same name: an error naming
//     both, and the stage is left in place. The plan may be the stale one.
//     No refresh adopts a stage whose lineage is not its chain's, and the
//     job's sweep removes the stage once it is older than the lag bound.
//   - Any stat or read that fails for another reason: an error, never "already
//     staged".
func existingStage(dir string, plan *RewritePlan, clean bool) (bool, error) {
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("stage a rewrite: %w", err)
	}
	if _, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker)); errors.Is(err, os.ErrNotExist) {
		if !clean {
			return false, fmt.Errorf("stage a rewrite: %s is there and it is unfinished", dir)
		}
		slog.Warn("removing an unfinished rewrite stage under this chain's name", "dir", dir)
		if err := os.RemoveAll(dir); err != nil {
			return false, fmt.Errorf("stage a rewrite: remove %s: %w", dir, err)
		}
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("stage a rewrite: %w", err)
	}
	s, err := ReadStagedRewrite(dir)
	if err != nil {
		return false, fmt.Errorf("stage a rewrite: a finished stage is there and its sidecar cannot be read: %w", err)
	}
	if got, want := s.lineage(), planLineage(plan); got != want {
		return false, fmt.Errorf("stage a rewrite: %s holds a finished stage of another chain (stage %+v, plan %+v); it is left in place",
			dir, got, want)
	}
	return true, nil
}

// stageInto does the work in dir: B', the comparison, the sidecar, _SUCCESS.
func stageInto(ctx context.Context, plan *RewritePlan, cfg StageConfig, dir string) (*StagedRewrite, error) {
	d := plan.delta
	if err := baselineintegrity.ValidateLocalFileOnce(plan.BasePath); err != nil {
		return nil, err
	}
	// The pairs too: their bytes are folded into B' and certified afresh by
	// the snapshot that takes it, and the comparison reads the same bytes on
	// both sides, so it cannot see a damaged value in them.
	for _, f := range d.Chain.Files {
		for _, p := range []string{f.Posdel, f.Upserts} {
			if err := baselineintegrity.ValidateLocalFileOnce(p); err != nil {
				return nil, err
			}
		}
	}
	// The base with the pinned chain applied, in the stage's own directory:
	// the space asked for covers it, and it goes with the stage on failure.
	local, cleanup, err := materializeBaseWithDelta(ctx, plan.BasePath, d, cfg.DuckDBTuning, dir, nil)
	if err != nil {
		return nil, fmt.Errorf("materialize the base with its chain: %w", err)
	}
	materialized := filepath.Dir(local)
	defer cleanup()

	// The footer a rewrite at pair N's cut would stamp, mirroring
	// publishWithTableDelta's mergeInput: the anchor, event mark and cut by
	// id are pair N's (fetchFloor over the pinned chain, with no Cut), the
	// time is pair N's own and never the clock, the CREATE TABLE is the
	// base's, and the source read is counted to pair N (foldedFromChain).
	_, anchor := fetchFloor(d.Meta.SnapshotTimestamp, plan.BaseMeta, d)
	last := d.Meta
	in := mergeInput{
		LocalBaselinePath: local,
		CreateTableSQL:    plan.BaseMeta.CreateTableSQL,
		Schema:            plan.Schema,
		Table:             plan.Table,
		PKCols:            plan.PKCols,
		Changes:           map[string]*query.ResultRow{},
		LastEventID:       anchor.LastEventID,
		DDLMark:           d.Meta.DDLMark,
		DuckDBTuning:      cfg.DuckDBTuning,
		SnapshotDir:       dir,
		SnapshotAt:        d.Meta.SnapshotTimestamp,
		SourceBaseline:    baselineMeta{Path: plan.BasePath, Time: d.Meta.DeltaChainStart, Metadata: anchor},
		FoldedFrom:        baseline.ChainSourceRead(plan.BaseMeta, &last),
	}
	rep := newTableReport(plan.Schema, plan.Table)
	if err := mergeBaselineIntoParquet(ctx, in, rep); err != nil {
		return nil, fmt.Errorf("write the rewritten file: %w", err)
	}
	// The copy is inside the stage: one left behind would be renamed into
	// place with it, so a removal that fails fails the stage.
	stageBeforeCleanup(materialized)
	cleanup()
	if _, err := os.Stat(materialized); !errors.Is(err, os.ErrNotExist) {
		why := "it is still there"
		if err != nil {
			why = err.Error()
		}
		return nil, fmt.Errorf("the base with its chain applied could not be removed from the stage (%s): %s", materialized, why)
	}
	// The chain read during the fold is the one planned: pair N's footer and
	// the chain's size as the plan saw them.
	if err := checkChainUnchanged(d); err != nil {
		return nil, err
	}
	rel := filepath.Join(plan.Schema, plan.Table+".parquet")
	out := filepath.Join(dir, rel)
	if err := stageAfterWrite(out, rep); err != nil {
		return nil, err
	}

	stageBeforeCompare(dir)
	verdict, err := compareStage(ctx, plan, out, cfg.DuckDBTuning)
	if err != nil {
		return nil, fmt.Errorf("compare the rewritten file with its chain: %w", err)
	}
	if !verdict.Match {
		return nil, fmt.Errorf("%w: the rewritten file does not hold what its chain holds: %s", ErrRewriteMismatch, verdict.Reason)
	}
	rowCountChecked := d.Meta.DeltaRows >= 0
	if rowCountChecked && verdict.Right.Rows != d.Meta.DeltaRows {
		return nil, fmt.Errorf("%w: the rewritten file holds %d rows, and pair %d records %d", ErrRewriteMismatch, verdict.Right.Rows, d.Meta.DeltaSeq, d.Meta.DeltaRows)
	}
	if !rowCountChecked {
		slog.Info("rewrite stage: the chain's newest pair records no row count, so the rewritten file's rows were checked against the chain only",
			"schema", plan.Schema, "table", plan.Table, "seq", d.Meta.DeltaSeq)
	}
	if rep.RowsWritten != verdict.Right.Rows {
		return nil, fmt.Errorf("%w: the writer reports %d rows and the rewritten file holds %d", ErrRewriteMismatch, rep.RowsWritten, verdict.Right.Rows)
	}
	// Durable before anything says the stage is finished: the file, and
	// its key index when one was written.
	if err := fsyncFile(out); err != nil {
		return nil, fmt.Errorf("sync the rewritten file: %w", err)
	}
	if ix := keyidx.PathFor(out); fileExists(ix) {
		if err := fsyncFile(ix); err != nil {
			return nil, fmt.Errorf("sync the rewritten file's key index: %w", err)
		}
	}
	keyIndex, keyIndexReason, err := keyIndexOutcome(out, rep.keyIndex)
	if err != nil {
		return nil, err
	}
	fi, err := os.Stat(out)
	if err != nil {
		return nil, err
	}
	// The manifest's own checksum and spelling, so the stage's and the
	// snapshot's can be compared as they are.
	sum, err := baselineintegrity.CRC32CFile(out)
	if err != nil {
		return nil, fmt.Errorf("checksum the rewritten file: %w", err)
	}
	lastPair := d.Chain.Last()
	s := &StagedRewrite{
		Schema: plan.Schema, Table: plan.Table, BasePath: plan.BasePath,
		BaseAnchor: baseAnchorString(plan.BaseMeta), BaseSize: plan.BaseSize, ChainStart: d.Meta.DeltaChainStart,
		Seq: lastPair.Seq, SeqLo: lastPair.SeqLo, PairUpserts: lastPair.Upserts,
		BinlogFile: d.Meta.BinlogFile, BinlogPos: d.Meta.BinlogPos, EventMark: d.Meta.EventMark,
		CutEventID: d.Meta.CutEventID, LastEventID: d.Meta.LastEventID, SnapshotTimestamp: d.Meta.SnapshotTimestamp,
		DeltaRows: d.Meta.DeltaRows, RowCountChecked: rowCountChecked,
		File: rel, Size: fi.Size(), CRC32C: sum, KeyIndex: keyIndex, KeyIndexReason: keyIndexReason,
		Rows: verdict.Right.Rows, Verdict: verdict,
		Finished: time.Now().UTC(),
	}
	// What the footer of B' says is what the sidecar says: the refresh
	// that takes B' resumes from the footer, and checks the sidecar.
	if err := checkStagedFooter(out, s); err != nil {
		return nil, err
	}
	body, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(dir, StagedMarkerFile), body); err != nil {
		return nil, err
	}
	// Last: a stage without it is unfinished, whatever else it holds.
	if err := writeFileSynced(filepath.Join(dir, baseline.SuccessMarker), nil); err != nil {
		return nil, err
	}
	if err := fsyncFile(dir); err != nil {
		return nil, fmt.Errorf("sync the stage: %w", err)
	}
	return s, nil
}

// checkStagedFooter re-reads the footer of B' and requires the anchor, ids, event
// mark and time it carries to be the ones the sidecar records.
func checkStagedFooter(path string, s *StagedRewrite) error {
	m, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		return fmt.Errorf("read back the rewritten file's footer: %w", err)
	}
	return compareStagedFooter(m, s)
}

// compareStagedFooter requires the footer m of a stage's file to record the
// anchor and time the sidecar s records (pair N's).
func compareStagedFooter(m baseline.DumpMetadata, s *StagedRewrite) error {
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"binlog file", m.BinlogFile, s.BinlogFile},
		{"binlog position", m.BinlogPos, s.BinlogPos},
		{"last event id", m.LastEventID, s.LastEventID},
		{"cut event id", m.CutEventID, s.CutEventID},
		{"event mark", m.EventMark, s.EventMark},
		{"snapshot time", m.SnapshotTimestamp.UTC(), s.SnapshotTimestamp.UTC()},
	} {
		if c.got != c.want {
			return fmt.Errorf("the rewritten file's footer records %s %v, and the chain's newest pair %v", c.name, c.got, c.want)
		}
	}
	return nil
}

// checkChainUnchanged re-reads pair N's footer and the size of every file of
// the pinned chain, and requires them to be what the plan read.
func checkChainUnchanged(d *tableDelta) error {
	last := d.Chain.Last()
	m, err := baseline.ReadParquetMetadata(last.Upserts)
	if err != nil {
		return fmt.Errorf("read back the footer of pair %d: %w", last.Seq, err)
	}
	if m.DeltaSeq != d.Meta.DeltaSeq || !m.DeltaChainStart.Equal(d.Meta.DeltaChainStart) || m.BinlogFile != d.Meta.BinlogFile ||
		m.BinlogPos != d.Meta.BinlogPos || m.LastEventID != d.Meta.LastEventID || m.CutEventID != d.Meta.CutEventID ||
		m.EventMark != d.Meta.EventMark || m.DeltaRows != d.Meta.DeltaRows || !m.SnapshotTimestamp.Equal(d.Meta.SnapshotTimestamp) {
		return fmt.Errorf("pair %d changed while the stage was folded: its footer is not the one planned", last.Seq)
	}
	var total int64
	for _, f := range d.Chain.Files {
		for _, p := range []string{f.Posdel, f.Upserts} {
			fi, err := os.Stat(p)
			if err != nil {
				return fmt.Errorf("size the chain's file %s: %w", p, err)
			}
			total += fi.Size()
		}
	}
	if total != d.PairSize {
		return fmt.Errorf("the chain changed while the stage was folded: its files hold %d bytes, and the plan read %d", total, d.PairSize)
	}
	return nil
}

// keyIndexOutcome names what became of the key index of B' (StagedRewrite.KeyIndex)
// from the writer's result: nil when the writer builds none for the table.
func keyIndexOutcome(out string, res *keyidx.Result) (string, string, error) {
	if res == nil {
		return "not_applicable", "the writer builds no key index for this table", nil
	}
	bound, err := keyidx.Bound(out)
	if err != nil {
		return "", "", fmt.Errorf("check the key index beside the rewritten file: %w", err)
	}
	switch {
	case bound:
		return "written", "", nil
	case res.Skipped != "" && !res.Warn:
		// A property of the table (keyidx's own split): the same every time.
		return "not_applicable", res.Skipped, nil
	case res.Skipped != "":
		return "skipped", res.Skipped, nil
	}
	return "not_written", "the build failed; the log says why", nil
}

// compareStage compares the base with the pinned chain against B', in a
// DuckDB session of its own with DuckDB's byte-wise collation.
func compareStage(ctx context.Context, plan *RewritePlan, bPath string, tuning duckdbutil.Tuning) (StateVerdict, error) {
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		return StateVerdict{}, fmt.Errorf("open duckdb: %w", err)
	}
	defer ddb.Close()
	applyDuckDBTuning(ctx, ddb, tuning)
	keys := make([]string, len(plan.PKCols))
	for i, c := range plan.PKCols {
		keys[i] = c.Name
	}
	lit := "'" + strings.ReplaceAll(duckdbutil.FileGlob(bPath), "'", "''") + "'"
	return CompareTableStates(ctx, ddb, baseWithChainSQL(plan.BasePath, plan.delta), "SELECT * FROM read_parquet("+lit+")", keys)
}

// writeFileSynced writes body to path and syncs it before it returns.
func writeFileSynced(path string, body []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

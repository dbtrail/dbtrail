package reconstruct

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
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
}

// RewritePlan is a table's base and its chain, read once and pinned.
type RewritePlan struct {
	Schema, Table string
	BasePath      string
	BaseMeta      baseline.DumpMetadata
	BaseSize      int64
	PKCols        []metadata.ColumnMeta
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
// (chainHardReason). The size rules are what a stage is for, so they are not
// looked at.
func PlanRewrite(ctx context.Context, in RewritePlanInput) (*RewritePlan, error) {
	if strings.HasPrefix(in.BasePath, "s3://") {
		return nil, refuseRewrite("the table's file is read from S3")
	}
	if len(in.PKCols) == 0 {
		return nil, refuseRewrite("the table has no primary key")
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
	fi, err := os.Stat(in.BasePath)
	if err != nil {
		return nil, fmt.Errorf("size %s: %w", in.BasePath, err)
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
	return &RewritePlan{
		Schema: in.Schema, Table: in.Table, BasePath: in.BasePath,
		BaseMeta: bmeta, BaseSize: fi.Size(), PKCols: in.PKCols, delta: d,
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
	// PairUpserts is pair N's upserts file as the plan listed it.
	PairUpserts       string    `json:"pair_upserts"`
	BinlogFile        string    `json:"binlog_file"`
	BinlogPos         int64     `json:"binlog_pos"`
	EventMark         string    `json:"event_mark,omitempty"`
	CutEventID        uint64    `json:"cut_event_id,omitempty"`
	LastEventID       uint64    `json:"last_event_id,omitempty"`
	SnapshotTimestamp time.Time `json:"snapshot_timestamp"`
	// DeltaRows is pair N's row count, -1 when it carries none.
	DeltaRows int64 `json:"delta_rows"`
	// File is B', relative to the stage directory.
	File     string       `json:"file"`
	Size     int64        `json:"size"`
	CRC32C   uint32       `json:"crc32c"`
	Rows     int64        `json:"rows"`
	Verdict  StateVerdict `json:"verdict"`
	Finished time.Time    `json:"finished_at"`
}

// Test seams. Production never reassigns them.
var (
	// stageAfterWrite runs on B' once the writer has closed it: a test
	// damages the file here to show the comparison refuses it.
	stageAfterWrite = func(path string) error { return nil }
	// stageBeforeCompare runs on the stage's working directory right before
	// the comparison.
	stageBeforeCompare = func(dir string) {}
)

// StageDir is the directory a finished stage of plan goes to under root.
func StageDir(root string, plan *RewritePlan) string {
	name := SnapshotDirName(plan.ChainStart()) + fmt.Sprintf("-%06d", plan.Seq())
	return filepath.Join(root, plan.Schema, plan.Table, name)
}

// StageRewrite folds the plan's base and pinned chain into B', compares the
// two, and returns the finished stage directory, which holds
// <schema>/<table>.parquet, its key index, StagedMarkerFile and
// baseline.SuccessMarker.
//
// The work is done in a locked working directory beside the final one (same
// filesystem; a killed process leaves it to the sweep, see workdir.go) and
// renamed into place once _SUCCESS is written in it, so a directory under the
// final name is always finished. Two calls over the same chain and pair both
// fold; the first rename wins and the second returns ErrRewriteStaged and
// removes its own work.
func StageRewrite(ctx context.Context, plan *RewritePlan, cfg StageConfig) (string, error) {
	if plan == nil || plan.delta == nil {
		return "", errors.New("stage a rewrite: no plan")
	}
	if cfg.Root == "" {
		return "", errors.New("stage a rewrite: no staging root")
	}
	final := StageDir(cfg.Root, plan)
	if done, err := finishedStage(final); err != nil {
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
	if _, err := stageInto(ctx, plan, cfg, work.path); err != nil {
		_ = work.remove()
		return "", fmt.Errorf("stage the rewrite of %s.%s at pair %d: %w", plan.Schema, plan.Table, plan.Seq(), err)
	}
	if err := os.Rename(work.path, final); err != nil {
		_ = work.remove()
		if done, _ := finishedStage(final); done {
			return "", fmt.Errorf("%w: %s", ErrRewriteStaged, final)
		}
		return "", fmt.Errorf("stage the rewrite of %s.%s: move the stage into place: %w", plan.Schema, plan.Table, err)
	}
	// The path is gone from under the lock: remove() removes nothing and
	// lets go of the lock.
	_ = work.remove()
	return final, nil
}

// finishedStage says whether dir is a finished stage. A directory under the
// final name without _SUCCESS is not one this code leaves (it renames only
// finished work), so it is removed.
func finishedStage(dir string) (bool, error) {
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("stage a rewrite: %w", err)
	}
	if _, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker)); err == nil {
		return true, nil
	}
	if err := os.RemoveAll(dir); err != nil {
		return false, fmt.Errorf("stage a rewrite: remove an unfinished stage %s: %w", dir, err)
	}
	return false, nil
}

// stageInto does the work in dir: B', the comparison, the sidecar, _SUCCESS.
func stageInto(ctx context.Context, plan *RewritePlan, cfg StageConfig, dir string) (*StagedRewrite, error) {
	d := plan.delta
	if err := baselineintegrity.ValidateLocalFileOnce(plan.BasePath); err != nil {
		return nil, err
	}
	// The base with the pinned chain applied, in the stage's own directory:
	// the space asked for covers it, and it goes with the stage on failure.
	local, cleanup, err := materializeBaseWithDelta(ctx, plan.BasePath, d, cfg.DuckDBTuning, dir, nil)
	if err != nil {
		return nil, fmt.Errorf("materialize the base with its chain: %w", err)
	}
	defer cleanup()

	// The footer a rewrite at pair N's cut would stamp, mirroring
	// publishWithTableDelta's mergeInput: the anchor, event mark and cut by
	// id are pair N's (fetchFloor over the pinned chain, with no Cut), the
	// time is pair N's own and never the clock, the CREATE TABLE is the
	// base's, and the source read is counted to pair N (foldedFromChain).
	_, anchor := fetchFloor(d.Meta.SnapshotTimestamp, plan.BaseMeta, d)
	if d.Meta.CaptureGap != "" {
		// Pairs inherit the base's line; a pair's line is the newer one.
		anchor.CaptureGap = d.Meta.CaptureGap
	}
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
	cleanup()
	rel := filepath.Join(plan.Schema, plan.Table+".parquet")
	out := filepath.Join(dir, rel)
	if err := stageAfterWrite(out); err != nil {
		return nil, err
	}

	stageBeforeCompare(dir)
	verdict, err := compareStage(ctx, plan, out, cfg.DuckDBTuning)
	if err != nil {
		return nil, fmt.Errorf("compare the rewritten file with its chain: %w", err)
	}
	if !verdict.Match {
		return nil, fmt.Errorf("the rewritten file does not hold what its chain holds: %s", verdict.Reason)
	}
	if d.Meta.DeltaRows >= 0 && verdict.Right.Rows != d.Meta.DeltaRows {
		return nil, fmt.Errorf("the rewritten file holds %d rows, and pair %d records %d", verdict.Right.Rows, d.Meta.DeltaSeq, d.Meta.DeltaRows)
	}
	if rep.RowsWritten != verdict.Right.Rows {
		return nil, fmt.Errorf("the writer reports %d rows and the rewritten file holds %d", rep.RowsWritten, verdict.Right.Rows)
	}
	size, sum, err := fileCRC32C(out)
	if err != nil {
		return nil, err
	}
	lastPair := d.Chain.Last()
	s := &StagedRewrite{
		Schema: plan.Schema, Table: plan.Table, BasePath: plan.BasePath,
		BaseAnchor: baseAnchorString(plan.BaseMeta), BaseSize: plan.BaseSize, ChainStart: d.Meta.DeltaChainStart,
		Seq: lastPair.Seq, SeqLo: lastPair.SeqLo, PairUpserts: lastPair.Upserts,
		BinlogFile: d.Meta.BinlogFile, BinlogPos: d.Meta.BinlogPos, EventMark: d.Meta.EventMark,
		CutEventID: d.Meta.CutEventID, LastEventID: d.Meta.LastEventID, SnapshotTimestamp: d.Meta.SnapshotTimestamp,
		DeltaRows: d.Meta.DeltaRows,
		File:      rel, Size: size, CRC32C: sum, Rows: verdict.Right.Rows, Verdict: verdict,
		Finished: time.Now().UTC(),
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
	return s, nil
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

// fileCRC32C is the size and CRC-32C (Castagnoli) of the file at path.
func fileCRC32C(path string) (int64, uint32, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, 0, fmt.Errorf("checksum %s: %w", path, err)
	}
	return n, h.Sum32(), nil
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

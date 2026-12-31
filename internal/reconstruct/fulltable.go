package reconstruct

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/duckdb/duckdb-go/v2" // DuckDB driver for parquet_scan baseline streaming
	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parquetquery"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/recovery"
	"github.com/dbtrail/dbtrail/internal/serverid"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// FullTableConfig drives ReconstructTables — the full-table merge-on-read
// entry point for #187. One Config instance covers one run; each table in
// Tables is reconstructed concurrently with at most Parallelism goroutines
// running at a time (a goroutine is spawned for every table, but a buffered-
// channel semaphore caps the number that actually do work).
//
// Supported primary-key types (#212 + #214):
//
//   - integer: int, smallint, tinyint, mediumint, bigint (+ unsigned)
//   - string: char, varchar, text, tinytext, mediumtext, longtext
//   - enum, set
//   - datetime, timestamp — canonicalized from DuckDB time.Time to the
//     go-mysql string format the indexer stores
//   - date — canonicalized to "2006-01-02"
//   - year
//   - decimal, numeric — pass-through string (go-mysql delivers a
//     pre-formatted string when useDecimal is false, which is the
//     bintrail default; baseline stores DECIMAL as parquet.String, so
//     both sides agree byte-for-byte)
//   - binary, varbinary, blob family — bytes; BINARY(n) padding trimmed (#1155)
//
// PK columns with any other type (FLOAT, DOUBLE, TIME, BIT, JSON, spatial
// types) are rejected at ReconstructTable entry with a hard error;
// supportedPKType in pk_canonicalize.go is the authoritative list. Adding a
// type means verifying its round-trip between event.BuildPKValues and the
// baseline Parquet end to end, so each is deferred behind its own follow-up
// issue.
//
// UPDATE events that mutate the primary key itself cannot be folded under one
// key: the change map is keyed by the before-image PK, so a changed PK would
// emit the after-image row under the OLD key and resurrect a row a later
// DELETE removed, duplicate one another event already targets, or (when its
// old key is reused) silently drop the moved row (#782). The paged fold
// (foldPage, every reconstruct and refresh path on a MySQL/MariaDB source)
// folds such an UPDATE as the two events it is, a DELETE of the old key and an
// INSERT of the new one at the UPDATE's own binary log position, and the
// window's "last change per key" rule resolves each shape above (#2501,
// splitPKChange says what still refuses there: a PostgreSQL window and a key
// whose decoded spelling is not the stored one). Three paths still REFUSE the
// run with an actionable error, by design: the shim's `_snapshot` and verify
// (SnapshotFullTableImages, which fetches one change per key and cannot
// rebuild the chain; its check, pkChangingUpdateInEvents, scans the raw
// event slice it is handed, and pkChangingUpdate is its map backstop), the
// Iceberg export (icebergexport/fold.go, its own per-event guard, not changed
// by #2501) and single-row reconstruct. There, re-snapshot the baseline at or
// after the PK change and reconstruct from the new one.
// Output formats FullTableConfig.OutputFormat accepts.
const (
	// OutputFormatMydumper writes a mydumper-compatible SQL dump directory —
	// the original full-table output (#187), and what the zero value resolves to.
	OutputFormatMydumper = "mydumper"
	// OutputFormatParquet writes a baseline snapshot in Parquet (#1169): the same
	// artifact `bintrail baseline` produces from a mydumper dump, so the output of
	// a reconstruct can itself anchor the next one.
	OutputFormatParquet = "parquet"
)

// SnapshotDirName renders a snapshot's directory name from its target instant,
// byte-identical to what baseline.Run produces (RFC3339 UTC with ':' replaced
// by '-' for filesystem portability). The name IS the snapshot's timestamp as
// far as FindBaseline is concerned, so this formatting is a compatibility
// contract, not a display choice. Exported for the console's backup detail
// and download surfaces, which resolve one snapshot's directory from its time.
func SnapshotDirName(at time.Time) string {
	return snapshotdir.Name(at)
}

type FullTableConfig struct {
	IndexDSN    string    // DSN for the bintrail index database
	BaselineSrc string    // local directory or s3:// URL of baselines
	Tables      []string  // "db.table" entries
	At          time.Time // target point-in-time
	OutputDir   string    // output root: the mydumper dump directory, or the baselines root under OutputFormatParquet
	ChunkSize   int64     // per-chunk SQL file size (0 → 256 MiB)
	// ExplicitAt says At is a point in the past a person asked for
	// (`bintrail reconstruct --at`), not the time a refresh runs to. The
	// binlog-renumbering and server checks then look only at what the read up
	// to At can see (ReadWindow, #2182): a restart or a move to another
	// server recorded after At leaves that read whole. Unset (every refresh,
	// and the command without --at), they check the whole index, as before.
	// A dump only: under OutputFormatParquet the window also ends at the
	// cut, the position of the first change past At, which after such a
	// restart is in the new numbering, so the whole-index check stays.
	ExplicitAt bool
	// SpaceCheck, when set, is called right before a file is created, with its
	// directory and the bytes it is expected to need: before each SQL chunk
	// (the chunk size), before a table's Parquet file (the size of the backup
	// file it is rebuilt from), and, when DownloadDir is set, before an s3://
	// previous snapshot is downloaded into it (the object's size, #2212). A
	// table carried forward unchanged never reaches it. An error stops that
	// table, whose files are then removed. The daemon checks free disk with it
	// (#1614).
	SpaceCheck func(dir string, need int64) error
	// DownloadDir, when set, is where an s3:// previous snapshot is downloaded
	// before it is merged (materializeBaselineLocal), in a temporary folder of
	// its own that is removed when the table is done. Empty: the system's
	// temporary directory, as the command line has always used. When set,
	// SpaceCheck is asked before each download, about that disk. With it
	// empty no download is checked. (Nothing sets it since #2431 removed the
	// S3-only servers that did.)
	// Never inside the snapshot directory itself: everything there is
	// uploaded.
	DownloadDir string

	// OutputFormat selects the artifact the run produces. The zero value means
	// "not specified" and resolves to OutputFormatMydumper, matching this
	// struct's existing convention for ArchiveFetcher/WarnEventThreshold.
	//
	// Under OutputFormatParquet the run writes a discoverable BASELINE SNAPSHOT
	// (#1169) instead of a SQL dump, and OutputDir is read as the baselines root
	// — the same path `bintrail baseline --output` takes — not as the directory
	// the files land in directly. See emitParquetSnapshot for the layout and the
	// anchoring contract.
	OutputFormat string

	// AllowChangesOnly lets a table with no snapshot at or before At be
	// written from its recorded changes alone (reconstructBinlogOnly). Such
	// output holds the rows those changes touched and nothing else, so the
	// zero value refuses the table with a ChangesOnlyError and writes nothing
	// for it. Only the CLI sets it, behind --allow-changes-only. A caller
	// that gives such a table a verdict of its own (drill, the console's
	// .sql build) reads the refusal with SplitChangesOnly and leaves this
	// off: built first and failed afterwards, the table's files would stay
	// on disk in a folder marked complete. A table written this way is
	// listed in the folder's baseline.ChangesOnlyMarkerFile, which
	// `bintrail baseline` reads. It changes nothing for OutputFormatParquet,
	// which always refuses.
	AllowChangesOnly bool

	// WriterID is the identity a Parquet snapshot is signed with (#1762).
	// Empty means "ask the index": the run reads the source's bintrail_id
	// from the index it folds (serverid.SnapshotWriterID), which is the
	// writer of THIS snapshot whoever wrote the one it builds on.
	// OutputFormatParquet only; a mydumper dump is not a snapshot in a
	// baselines root and is never signed.
	WriterID string

	// BaselineOverride gives a table a base other than the snapshot the run
	// would find for it (#2640): "schema.table", spelled as in Tables, to the
	// absolute local path of a table file read again from the source,
	// <folder>/<schema>/<table>.parquet, where <folder> is named after the
	// time of that read like a snapshot directory, carries its _SUCCESS
	// marker, and is OUTSIDE BaselineSrc and OutputDir. The table is folded
	// from that file to the run's cut like any other, so a statement that
	// refuses the snapshot's file and ran before the read no longer does.
	// OutputFormatParquet only, MySQL and MariaDB only.
	//
	// An entry that cannot be used refuses (ErrBaselineOverride), and one
	// read past the point the run reaches refuses with
	// ErrBaselineOverrideAhead; the table is never folded from the snapshot
	// instead. The caller keeps the folder until the run returns: nothing
	// here holds it against a cleanup, and nothing here removes it. The
	// published snapshot may share the file with it by hard link, so the
	// folder is removed afterwards, never written again in place. Nil, the
	// zero value: every table is folded from the snapshot found for it.
	//
	// Not for every table of a run at once: the record of skipped views is
	// carried from the snapshot of a table folded the usual way, and a run
	// with none publishes without that record.
	BaselineOverride map[string]string

	// RereadStoredValues names the tables, "schema.table" as in Tables, that
	// the run refuses (ErrSchemaChanged) when their copy may hold a value of
	// an added column as the index stores it (#3836), so that the caller
	// reads them again from the source. A table not named is updated and the
	// finding is said (TableReport.StoredValues). OutputFormatParquet only.
	RereadStoredValues []string

	// KeepDeletedRows writes the rows the window's DELETEs removed beside the
	// snapshots (#3935, keptrows.go), for a reader that asks for a table
	// "since X, deletes not applied". OutputFormatParquet and a MySQL or
	// MariaDB source only.
	KeepDeletedRows bool
	// keptSoFar is what the kept rows cover, zero when nothing was kept yet.
	// Set by ReconstructTables.
	keptSoFar baseline.KeptCoverage

	// snapshotDir and cut are per-run state ReconstructTables resolves once and
	// hands to each ReconstructTable goroutine. Unexported because they are
	// derived, not configured: setting them from outside would let a caller
	// anchor a snapshot at a coordinate unrelated to the events it folded.
	//
	// snapshotDir is <OutputDir>/<at, RFC3339 with ':' → '-'>, the directory
	// FindBaseline discovers. cut is the binlog coordinate the snapshot is
	// anchored at (nil when the index holds no events); see ResolveSnapshotCut.
	snapshotDir string
	cut         *query.BinlogPos
	// cutEventID is the same cut by id (resolveSnapshotCutDetail, #3497), and
	// idOrder says a stream alone wrote this MySQL index, so ascending id is
	// the order of capture and a window may be read by id (byEventIDWindow).
	cutEventID uint64
	idOrder    bool
	// heads is the live index as the run saw it right after resolving cut:
	// what each table's fetch reads its time floor from (#2138). nil outside
	// Parquet mode, where each fetch reads its own.
	heads *query.PartitionHeads
	// archiveCuts is where each table's fetch reads the cut it was last
	// checked through, so archives before it are not read again (#2152). nil
	// for a direct ReconstructTable caller: no cut, the time-bounded rule.
	archiveCuts *archiveCuts
	// archivesChecked is runChecksArchives for this run: whether its cut is
	// what its snapshot directory records for its tables (archiveCuts).
	archivesChecked bool
	// ddlMark is the run's DDL mark, encoded (ddl_mark.go): the newest
	// schema_changes row, read before the cut and so before any table's
	// check. "" when the index was not written by a stream or holds no row.
	ddlMark string
	// eventMark is the run's event mark, encoded (renumbered.go): the newest
	// binlog_events row, read before the cut. It is stamped beside the cut on
	// every file this run writes, so the next run can tell a binlog numbering
	// that started over from an empty window. "" when the index was not
	// written by a stream or holds no event.
	eventMark string
	// schemaAt is the schema snapshot in effect at At, and schemaAtTime when it
	// was taken (#1651): the column-type check compares against it, not the
	// latest snapshot, and only for a baseline older than it. nil when the
	// snapshot history cannot be read; the check then compares names only.
	schemaAt     *metadata.Resolver
	schemaAtTime time.Time
	// pgRun is where every PostgreSQL fold of a Parquet-mode run stops, read
	// once for the run (#1596; see pgRunEnd). nil when the index does not
	// record a PostgreSQL source, or outside Parquet mode.
	pgRun       *pgRunEnd
	Parallelism int  // max concurrent tables (0 → runtime.NumCPU())
	AllowGaps   bool // false = strict abort on gaps (default for reconstruct)

	// CarryForwardUnchanged publishes a table that had NO events in the window
	// by carrying its previous Parquet file forward (a hard link where the
	// filesystem allows one) instead of folding an empty change map over it and
	// re-emitting the same rows. OutputFormatParquet only.
	//
	// Opt-in at this layer, and the zero value is the conservative one. The rows are the same
	// either way; what changes is the representation on disk. See
	// carryForwardEligible for the trade-offs an operator is agreeing to.
	CarryForwardUnchanged bool

	// TableDeltas stops a refresh from rewriting a changed table (#1638): the
	// table's Parquet file is carried forward and the change is written as two
	// small files beside it. OutputFormatParquet only. See tabledelta.go.
	//
	// OPT-IN, and turning it back off needs nothing else: the next run folds
	// from each base alone, rewrites every table the old way and writes no
	// delta, so the snapshot after it has today's layout again.
	TableDeltas bool
	// CompactDir is where a compaction job leaves range pairs for a refresh
	// to adopt (#1723): "<CompactDir>/<schema>/<table>/<chain start>/", one
	// complete range pair plus a _SUCCESS marker. Empty: nothing is adopted.
	CompactDir string
	// StagedRoot is where a rewrite staged outside the refresh waits for a
	// refresh to take it (#3681, StageRewrite):
	// "<StagedRoot>/<schema>/<table>/<chain start>-<seq>/". A table whose
	// current chain has a stage there that passes every check
	// (adoptStagedBase) is folded from that stage's file instead of from its
	// base and chain, and starts a new chain over it. Empty: nothing is
	// adopted and nothing under it is touched.
	//
	// Two things the caller owes it. It is on the filesystem of the
	// snapshots: the stage's file is linked into the new snapshot, and across
	// filesystems it is copied whole inside the refresh, without its key
	// index. And it is set only on a refresh of the newest snapshot: a run at
	// an earlier --at reads an older chain, and removes, as not of that
	// chain, stages of the current one. Ignored under AllowGaps.
	StagedRoot string
	// RewriteMaxLag is the most a staged rewrite's pair N may be older than
	// the refresh that adopts it (At); past it the stage is removed and the
	// table folds as it would without it. Zero: DefaultRewriteMaxLag.
	//
	// From below it must exceed one refresh interval plus the time the job
	// takes to stage the table's rewrite, or a stage is born too old to be
	// adopted. From above it must stay well below how long the index keeps
	// events (the adopting refresh reads its window from pair N's time) and
	// below ChainStartFloor's distance and the chain age rule. The daemon sets
	// it from its refresh interval. PlanRewrite refuses a chain whose pair N
	// is already past it (RewritePlanInput.MaxLag, which should be the same
	// value).
	RewriteMaxLag time.Duration
	// ChainStartFloor ends a chain of deltas that started at or before it
	// (#1904): the table is written in full again, and a new chain starts at
	// At. A reader of a table with a chain fetches events from the chain's
	// start, and a refresh that only adds a pair leaves that start where it
	// was, so on a quiet server nothing else moves it before the index drops
	// the events it needs. The daemon's refresh sets it from how far back the
	// index still keeps events; the zero value ends nothing on this ground.
	ChainStartFloor time.Time
	// MaxChainUpserts ends a table's chain of deltas once its upserts files
	// together pass it (#2210): the daemon sets half of the console's fold
	// line, so a statement over the table reads a short chain from the newest
	// copy. Zero: no such rule.
	MaxChainUpserts int64
	// MaxResolvedChainUpserts is the line, in place of MaxChainUpserts, for a
	// table ChainResolved answers for (#2261): a statement reads such a table
	// through its resolved pair (#2231), so the length of its chain is not
	// what the statement pays, and MaxChainUpserts, which does not look at
	// the table, had an 80 M row table written in full as often as a small
	// one. The share rule (tableDeltaMaxFraction) is what ends that chain
	// instead. This line stays as a ceiling for the refresh whose pair is not
	// written yet, when a statement reads the chain itself: the daemon sets
	// half of the size past which SQL on the copy answers from an earlier
	// copy. Zero, or not above MaxChainUpserts: every table keeps
	// MaxChainUpserts.
	MaxResolvedChainUpserts int64
	// ChainResolved says whether the chain beside a previous table file is
	// read through its resolved pair. Nil: no table is.
	ChainResolved func(basePath string, chain *baseline.TableDeltaChain) bool

	// WarnEventThreshold logs a loud warning when a table's fetched event count
	// exceeds it. The event window itself is PAGED since #1097, so the resident
	// cost this warns about is the change map: one entry per touched PK, which
	// paging does not bound (#1107). The event count stays the trigger because
	// it is what the fetch knows (#654).
	//
	// 0 = disabled, and it is the zero value, so a direct library caller is
	// silent unless it opts in. Both the CLI (--warn-event-threshold) and the
	// in-daemon folds (consoleapp's daemonFoldWarnEventThreshold) default it to
	// 5,000,000; keep those in step.
	//
	// The reported threshold is SCALED by Parallelism (#842), so two callers
	// with the same raw value warn at the same TOTAL concurrent event volume
	// while their per-table triggers differ.
	WarnEventThreshold int64

	// MaxTouchedRows is how many distinct changed rows a table's fold may hold
	// in memory (#1107). Past it, the merge over a baseline moves the changes to
	// disk and runs in passes (changespill.go), refusing only when one of its
	// groups alone passes this; the binlog-only fallback refuses past it. The change map holds
	// one full row image per distinct changed row until the merge, and paging
	// the fetch does not bound it; on a host that also runs capture, a fold
	// after a long outage grew past the machine's memory.
	//
	// Like WarnEventThreshold it is a per-RUN figure divided by the effective
	// parallelism, because peak memory is the sum of the maps of the tables
	// folding at once. It counts rows, not bytes: the cost of a row is its
	// width, and measured maps ran from about 4 KB to about 19 KB per row, so
	// the same count can mean a fourfold difference in memory.
	//
	// 0 = no limit, the zero value: attended CLI runs do not set it. The
	// refusal wraps ErrTouchedRowBudget.
	MaxTouchedRows int64

	// MaxChangeBytes is the same budget in bytes (#2207): past it, by an
	// estimate of what the changes take on the heap, the merge over a baseline
	// moves them to disk and sizes its passes to it. It never refuses; the
	// binlog-only fallback, which cannot spill, ignores it. Rows alone let a
	// wide table's million changed rows take 2.2 GB live (4 GB with the
	// collector's headroom) per table on a measured TPC-C-like fold. Per-RUN,
	// divided by the effective parallelism like MaxTouchedRows. 0 = no limit.
	MaxChangeBytes int64

	// RemediationHint replaces the advice attached to that warning.
	//
	// Empty uses the wording for the attended CLI commands, which names the
	// flags those commands actually register. That wording is WRONG on a daemon:
	// bintrail-console registers no --at, --parallelism or --warn-event-threshold,
	// so an operator told to lower one goes looking for a flag their binary does
	// not have. Same class as the project's rule that an MCP error must never
	// name a CLI flag the client cannot pass. A caller on such a surface sets
	// advice its own operator can act on.
	RemediationHint string

	// FetchBatchSize is the page size used to stream a table's event window
	// (#1097). 0 → query.DefaultStreamBatchSize, the zero-value convention this
	// struct already uses for ArchiveFetcher/WarnEventThreshold/DuckDBTuning.
	//
	// It trades resident memory against round trips: a page holds both decoded
	// JSON row images per event (roughly 1-2 KB per event on a narrow table),
	// while each page costs one MySQL query plus one read per archive source.
	//
	// The archive cost is not uniform, and the arithmetic matters for S3, where
	// parquetquery downloads each file rather than scanning it in place. Cursor
	// scoping advances at HOUR granularity and archive partitions are hourly,
	// so a given hour's file is re-fetched roughly (events in that hour /
	// FetchBatchSize) times — ~1x at the default for an hour holding 100k
	// events, ~10x for one holding 1M. Shrinking this is therefore free only up
	// to the point where a page stops spanning a whole busy hour.
	FetchBatchSize int

	// ArchiveFetcher fetches archived binlog events for a table. nil →
	// parquetquery.Fetch (the container-safe DuckDB budget). The CLI sets it
	// to a tuned fetcher under --ultrafast so the flag is honored on the
	// full-table path, not just single-row reconstruct (#510).
	ArchiveFetcher query.ArchiveFetcher

	// DuckDBTuning is the resource budget applied to the merge/baseline DuckDB
	// sessions this package opens directly (mergeBaselineImages,
	// materializeBaselineLocal's S3 download) — the ArchiveFetcher above only
	// covers archive Parquet reads, not these (#842). The zero value means
	// "not specified" (mirrors ArchiveFetcher==nil and WarnEventThreshold==0
	// on this same struct) and falls back to duckdbutil.DefaultTuning(), the
	// same container-safe 2-threads/4GB budget parquetquery.Fetch applies —
	// without this, each of these DuckDB instances defaulted to ~80% of host
	// RAM regardless of any --ultrafast/--duckdb-* flag the caller set. The
	// CLI sets this to the same resolved Tuning it hands ArchiveFetcher, so an
	// explicit operator flag is honored here too, not just on archive reads.
	// Under the daemon the zero value takes the job's budget from ctx first
	// (duckdbutil.WithSessionTuning, #2385), sized from the host.
	DuckDBTuning duckdbutil.Tuning
}

// effectiveDuckDBTuning normalizes a caller-supplied Tuning for the merge/
// baseline DuckDB sessions this package opens (#842): the zero value means
// "not specified" and falls back to the container-safe budget
// (duckdbutil.DefaultTuning()) rather than DuckDB's native host-greedy default
// (~80% RAM, one thread per core). A caller that genuinely wants the
// host-greedy budget passes duckdbutil.Ultrafast() (which sets S3Direct, so it
// is never the zero value) or any other explicit non-zero Tuning.
func effectiveDuckDBTuning(t duckdbutil.Tuning) duckdbutil.Tuning {
	return effectiveDuckDBTuningFor(context.Background(), t)
}

// effectiveDuckDBTuningFor is effectiveDuckDBTuning with the zero value
// falling back to the budget the caller's job put on ctx
// (duckdbutil.WithSessionTuning, #2385) before DefaultTuning.
func effectiveDuckDBTuningFor(ctx context.Context, t duckdbutil.Tuning) duckdbutil.Tuning {
	if t == (duckdbutil.Tuning{}) {
		return duckdbutil.DefaultTuningFor(ctx)
	}
	return t
}

// applyDuckDBTuning normalizes t via effectiveDuckDBTuning and applies it to a
// freshly opened DuckDB session, ALWAYS paired with
// duckdbutil.SetTempDirectory: a memory_limit cap with nowhere to spill is
// worse than no cap at all (see duckdbutil.Tuning.Apply's doc comment). Every
// DuckDB session this package opens for the merge/baseline path goes through
// this single call so the pairing can't be forgotten at a future call site.
func applyDuckDBTuning(ctx context.Context, db *sql.DB, t duckdbutil.Tuning) {
	effectiveDuckDBTuningFor(ctx, t).Apply(ctx, db)
	duckdbutil.SetTempDirectory(ctx, db)
}

// TableReport carries the per-table outcome stats that the CLI summary prints,
// plus what the run needs from each table afterwards (SourceSnapshotDir).
type TableReport struct {
	Schema, Table string
	// LeftOut, when set, is why a snapshot update left this table out of the
	// snapshot it published (#3467): a column of a type a server extension
	// defines, so capture records nothing for it, or rows a build before
	// #3467 stored with such a column. No file is written for it, and the
	// other tables publish: one such table never holds back the server's copy.
	LeftOut string
	// SourceSnapshot is the snapshot the table's baseline was read from, a
	// local directory or an s3:// URL ("" for no baseline). The record of
	// skipped views is carried from the newest of them (#1879).
	SourceSnapshot string
	// SourceSnapshotDir is the LOCAL snapshot directory the table's baseline
	// was read from ("" for S3 or no baseline). The manifest writer takes the
	// digests of files linked forward from it instead of hashing them again
	// (#1717).
	SourceSnapshotDir string
	// sourceAt is the time of the snapshot, or of the read, the table was
	// folded from: where its window of changes starts. Zero with no baseline.
	sourceAt      time.Time
	BaselineRows  int64 // rows streamed through from the baseline unchanged
	EventsApplied int64 // total events observed from the event index
	// keptPending is set when capture had not passed the read the table came
	// from, so what was deleted before that read may still be coming in;
	// keptLost when that could not be read (keptSink.addBefore).
	keptPending, keptLost bool
	KeptRows              int64 // DELETEs of the window staged as kept rows (#3935); 0 unless FullTableConfig.KeepDeletedRows
	// FetchDuration / FoldDuration split the event window's wall time between
	// waiting on the fetch (archive discovery and the planner included) and
	// folding pages in Go (#1720). A carried-forward table walked its window
	// too (that is how it learned it had no events), so it carries a real
	// FetchDuration and a FoldDuration of zero: no page, no fold. A window
	// empty by position, or a refusal before the fetch, leaves both zero.
	FetchDuration, FoldDuration time.Duration
	InsertsEmitted              int64 // rows appended after the baseline pass (new PKs)
	UpdatesApplied              int64 // baseline rows whose PK matched an UPDATE/INSERT event
	DeletesSkipped              int64 // baseline rows whose PK matched a DELETE event
	// RowsWritten counts the row tuples actually written into chunk files —
	// the writer's own tally, exact by construction (not derived from the
	// baseline/insert/delete counters). `bintrail drill` loads the dump and
	// checks COUNT(*) against it.
	RowsWritten int64
	Files       []string
	// keyIndex is what keyidx.WriteBeside returned for the file the merge
	// wrote, nil when it built none (wantKeyIndex). Read by the rewrite
	// stage (#3681), which records it.
	keyIndex *keyidx.Result
	// PsqlCopy locates the data inside a psql output's one file, for a
	// loader that cannot hand the whole file to psql: a COPY's rows follow
	// its statement inline, which only psql's own reader splits off. Nil for
	// every other output.
	PsqlCopy *PsqlCopy
	Duration time.Duration
	// BinlogOnly is true when the table had no baseline at all and was
	// recovered entirely from the binlog (#766's ErrNoBaseline fallback,
	// reconstructBinlogOnly). Files is non-empty in this case too, so
	// ReconstructTables' shared-metadata-file selector must check this flag
	// as well — a binlog-only report has no baseline GTID/binlog coordinates
	// to embed in the metadata file.
	BinlogOnly bool
	// PG is true for a table of a PostgreSQL source: a reader of its
	// published file starts where the file's footer says (PGDeltaWindow),
	// which can be before the snapshot's time.
	PG bool
	// CarriedForward is true when the delta window held no events for this
	// table, so its previous Parquet file was published into the new snapshot
	// unchanged instead of being folded and re-emitted. The row counters above
	// are all zero in that case — nothing was streamed, applied or written —
	// and reading them as "the table is empty" would be wrong. See carryForward
	// for why an untouched table's anchor stays valid.
	CarriedForward bool
	// CarriedByLink narrows CarriedForward to the arm that shares the
	// previous file's inode — the only one that saves disk (#1578). A carried
	// table with this false was published by a full COPY (no-link filesystem,
	// a permission fault, or a cross-device output): still a reuse — no fold
	// ran, no source was read — but every byte was written again, and a
	// consumer that renders "reused" as a disk saving must count THIS, not
	// CarriedForward, or it confirms a saving the daemon log denies.
	CarriedByLink bool
	// NotCovered, set with CarriedForward on a PostgreSQL table capture
	// dropped changes of since its rows were read (pgskips.go), or on a MySQL
	// table whose first update after a full read waits for capture to pass
	// the read (postponeAfterFullRead, #3577), or on a MySQL table capture
	// leaves out (carryUncaptured, #3621), says why the table was
	// published as it was instead of brought up to date.
	NotCovered string
	// PGChainFault, on a PostgreSQL table, says why it was written again in
	// full, row by row, instead of as its file and a delta: the
	// delta beside its file, checked when its chain ended, held keys wrongly
	// or could not be checked (pgChainKeysError). Empty when nothing of the
	// kind happened.
	PGChainFault string

	// TableDelta is true when the table was published as its previous file
	// plus a chain of deltas beside it instead of being rewritten (#1638,
	// #1718). DeltaPairWritten says whether this run wrote a pair at all (an
	// empty window over an existing chain writes none). DeltaSeq is the
	// sequence of the pair this run wrote (or of the chain's last pair when
	// none was written);
	// DeltaDeadRows and DeltaUpsertRows are what THIS run's pair holds, its
	// window and nothing accumulated; DeltaChainFiles is how many pairs the
	// chain has now and DeltaChainCopied how many of the carried pairs had to
	// be copied because a hard link failed. DeltaCompacted, when set, says why
	// a run with deltas on rewrote the table anyway. All zero with deltas off.
	TableDelta       bool
	DeltaPairWritten bool
	DeltaSeq         int
	DeltaDeadRows    int64
	DeltaUpsertRows  int64
	DeltaChainFiles  int
	DeltaChainCopied int
	DeltaCompacted   string
	// DeltaSpillPasses is how many passes this run's pair was written in when
	// the window's changes were on disk (#2126); zero for a pair written from
	// memory, and for a rewrite.
	DeltaSpillPasses int
	// StoredValues says the copy of this table may hold a value of an added
	// column as the index stores it, written by an earlier version (#3836,
	// addedValuesChecked). The table was updated all the same.
	StoredValues string
	// PGTypedFallback, on a PostgreSQL table, says why it was written with
	// every column as text when a snapshot of it stores some typed (#3315,
	// #3383): writing it typed failed for a reason that is not one of its
	// values, so the table is right but loses what its typed columns and key
	// make faster until the next write. Empty when it was written typed,
	// when nothing of it is stored typed, or when a value of it has no single
	// spelling as its type (the table is then text by rule, as a snapshot of
	// it is).
	PGTypedFallback string
	// PGSortFallback, on a PostgreSQL table, says why it was not written in
	// the order of its key with PGSortedCopyEnv on (#3392): the sort had no
	// room, or the write in that order failed. The table is right, and the file as it would be with
	// the switch off. Empty when it was written in order, when the switch is
	// off, or when the table is one that is not sorted (pgSortKey).
	PGSortFallback string
	// LookupDuration and LookupRows are what locating the base rows the
	// window touched cost (#2496): the time spent in that lookup and the
	// base rows it examined (the matches when the keys were joined in
	// DuckDB, every base row per pass when they were scanned through Go,
	// and on the index path the index records that matched, which is the
	// positions returned: no base row is examined there at all), summed
	// over the passes of a spilled window. Zero for a rewrite and
	// for a window with no changes, which looks nothing up.
	LookupDuration time.Duration
	LookupRows     int64
	// LookupPath is the path that resolved the lookup (#2496, slice 3):
	// "index" (the key index beside the base), "join" (integer keys joined
	// in DuckDB), "scan" (every base row through Go), "mixed" when the
	// passes of a spilled window took different ones, "" when nothing was
	// looked up. LookupBlocks is the index blocks read, summed. LookupBuilt
	// is the time the lookup spent building the key index beside the base
	// because the base had none, or an unusable one (#2496, slice 4): once
	// per version of the base, so it is reported beside the refresh it hit
	// (lookup_index_built_ms in the per-table line, only when above zero).
	LookupPath   string
	LookupBlocks int64
	LookupBuilt  time.Duration
	// DeltaCompactedRange is "<lo>-<hi>" when this run adopted a compaction
	// job's range pair in place of the chain's first pairs (#1723).
	DeltaCompactedRange string
	// DeltaStagedAdopted is the stage directory this run took the table's
	// base from (#3681, FullTableConfig.StagedRoot), when it did: the table
	// was folded from a rewrite staged outside the refresh, not from its
	// previous base and chain. Empty otherwise. It says what this table's
	// fold did, not that the snapshot was published: it is meaningful only
	// when the whole run returned no error, since another table can still
	// leave the snapshot incomplete (the stage then stays, and the next
	// refresh takes it again).
	DeltaStagedAdopted string

	// The refresh's arithmetic (#2505), filled by a refresh with table
	// deltas that wrote a pair or rewrote the table, and ArithmeticChecked
	// then: WindowInserts and WindowDeletes are the window's INSERT and
	// DELETE events, RowsBefore the resolved rows the window was folded
	// over and RowsAfter the rows the published state holds, -1 when the
	// refresh could not know them (newTableReport starts them there, so a
	// carried-forward table, a table of the ordinary line or a run without
	// deltas never reads as an empty table that was counted).
	// ArithmeticProblems is empty when the numbers close (or could not be
	// checked), else what did not, in the words the error line used; the
	// table is published either way.
	ArithmeticChecked            bool
	WindowInserts, WindowDeletes int64
	RowsBefore, RowsAfter        int64
	ArithmeticProblems           []string
}

// newTableReport is a table's report before anything ran: the row counts
// of the arithmetic (#2505) start unknown (-1), not at zero.
// addLookup adds one lookup's outcome to the report: rows and blocks sum,
// the path is the one every pass took or "mixed".
func (r *TableReport) addLookup(st lookupStats) {
	r.LookupRows += int64(st.Examined)
	r.LookupBlocks += int64(st.IndexBlocks)
	r.LookupBuilt += st.Built
	switch {
	case r.LookupPath == "":
		r.LookupPath = st.Path
	case r.LookupPath != st.Path:
		r.LookupPath = "mixed"
	}
}

func newTableReport(schema, table string) *TableReport {
	return &TableReport{Schema: schema, Table: table, RowsBefore: -1, RowsAfter: -1}
}

// fetchFloor decides where a run with deltas on fetches from: the chain's last
// pair when there is a usable chain (its anchor, and its own stamp as the
// coarse time floor), else the base's own anchor. In that second case the
// floor is the EARLIER of FindBaseline's time and the base's own stamp: a
// chain set aside as computed against ANOTHER base (someone put an older
// table file under the chain's name) still made FindBaseline report the
// chain's start, and a floor derived from it would sit after events the
// base's anchor has yet to see, which the fetch would then drop without an
// error (#1718). Pure, so the rule is testable without an index.
//
// The time returned here is NOT where the fetch ends up starting (#2138). It
// is a wall clock: a refresh stamps its files with its own time and a dump
// with the dump host's, while the index files every event under the time its
// statement ran on the source. An event the index receives later than it ran
// (capture catching up after an outage, a source that is a delayed replica)
// is after the anchor's position and hours before this time, and a floor
// taken from this time alone left it out of every later snapshot, silently.
// The merged fetch therefore settles the floor itself, from the index: see
// query.PartitionHeads. What this function still decides is the anchor, and
// the latest instant that floor may be.
func fetchFloor(snapshotTime time.Time, bmeta baseline.DumpMetadata, prev *tableDelta) (since time.Time, anchor baseline.DumpMetadata) {
	since, anchor = snapshotTime, bmeta
	switch {
	case prev != nil:
		since = prev.Meta.SnapshotTimestamp
		// The definition's floor stays the BASE's (#3757): the base's footer
		// is what holds the CREATE TABLE, and a pair moves the position
		// below past statements whose definition is not stored yet. Said
		// here, before the position is replaced, so every file written from
		// this anchor carries the base's floor and not the pair's place.
		if p := definitionFloor(bmeta); p != nil {
			anchor.DefinitionFrom = fmt.Sprintf("%s:%d", p.File, p.Pos)
		}
		// Position and id come from the SAME footer: a stamp names the last
		// id applied up to that position, and pairing it with another file's
		// position would floor the fetch on an id that position never saw.
		anchor.BinlogFile, anchor.BinlogPos, anchor.LastEventID = prev.Meta.BinlogFile, prev.Meta.BinlogPos, prev.Meta.LastEventID
		// And the cut by id (#3497), from the same footer for the same reason.
		anchor.CutEventID = prev.Meta.CutEventID
		// The event mark too (#2160): it says where events stood when THAT
		// position was taken, so it is only meaningful beside it.
		anchor.EventMark = prev.Meta.EventMark
	case !bmeta.SnapshotTimestamp.IsZero() && bmeta.SnapshotTimestamp.Before(since):
		since = bmeta.SnapshotTimestamp
	}
	return since, anchor
}

// shouldWarnEvents reports whether a fetched event count should trigger the
// large-window memory warning (#654). threshold <= 0 disables the warning, so
// the zero-value FullTableConfig stays silent for direct library callers.
func shouldWarnEvents(n, threshold int64) bool {
	return threshold > 0 && n > threshold
}

// scaledEventThreshold divides threshold by parallelism so a per-table
// warning threshold reflects the RAM footprint of parallelism tables
// reconstructing CONCURRENTLY, not just one (#842): ReconstructTables runs up
// to Parallelism table goroutines at a time, each holding its own page +
// change map in memory, so a per-table threshold alone lets N tables
// each just under the limit pass silently while the process holds N times
// that much. threshold<=0 (disabled) and parallelism<=1 (no concurrency to
// account for) pass through unchanged. The division floors, with a minimum of
// 1 so a very large parallelism never silences the warning outright.
func scaledEventThreshold(threshold int64, parallelism int) int64 {
	if threshold <= 0 || parallelism <= 1 {
		return threshold
	}
	scaled := threshold / int64(parallelism)
	if scaled < 1 {
		scaled = 1
	}
	return scaled
}

// effectiveParallelism returns the divisor scaledEventThreshold should use for
// this run: cfg.Parallelism (defaulting to runtime.NumCPU() the same way
// ReconstructTables does), clamped down to len(cfg.Tables) when that's
// smaller. Without the clamp, a single-table run (cfg.Tables has one entry)
// on a big box would divide the threshold by NumCPU purely because
// Parallelism defaults high, warning on a table nowhere near actually running
// concurrently with anything — only min(Parallelism, len(Tables)) tables can
// ever be in flight at once, so that's the real upper bound on concurrent RAM
// this run can hold. Extracted so callers that don't go through
// ReconstructTables' own Parallelism normalization (a direct ReconstructTable
// or reconstructBinlogOnly caller, or a unit test) still get the right
// divisor.
func effectiveParallelism(cfg FullTableConfig) int {
	p := cfg.Parallelism
	if p <= 0 {
		p = runtime.NumCPU()
	}
	if n := len(cfg.Tables); n > 0 && n < p {
		p = n
	}
	return p
}

// maybeWarnEventVolume emits the #654 large-window memory warning when the
// fetched event count exceeds threshold, SCALED by parallelism (#842) so the
// warning reflects the total concurrent RAM footprint across every table
// ReconstructTables may run at once, not just this one. Extracted from
// ReconstructTable so the emission — not just the predicate — is unit-testable.
func maybeWarnEventVolume(schema, table string, n int64, threshold int64, parallelism int, remediation string) {
	effThreshold := scaledEventThreshold(threshold, parallelism)
	if !shouldWarnEvents(n, effThreshold) {
		return
	}
	// The event window itself is streamed a page at a time since #1097, so the
	// resident cost this warns about is the change map — one entry per DISTINCT
	// touched row, which paging does not bound (that is #1107). The event count
	// stays the trigger because it is what the fetch knows; a window this large
	// is the reliable predictor of a map large enough to matter.
	slog.Warn("reconstruct: very large event window — full-table reconstruct holds one change-map "+
		"entry per touched row in memory and may exhaust RAM",
		"schema", schema, "table", table,
		"events", n, "threshold", effThreshold, "raw_threshold", threshold, "parallelism", parallelism,
		"hint", remediationOrDefault(remediation))
}

// withFoldBudgets copies every caller-facing budget from a FullTableConfig onto
// the foldConfig a fold actually runs with.
//
// It exists because these four assignments used to be written out at each
// foldEventWindow call site, and a one-line deletion at EITHER site silently
// reverted the budget with the whole suite green: nothing drives
// FullTableConfig through foldConfig into the warning, so the seam had no
// coverage at all. One function means one place to delete and one place to
// test.
func withFoldBudgets(cfg FullTableConfig, fc foldConfig) foldConfig {
	fc.BatchSize = cfg.FetchBatchSize
	fc.WarnEventThreshold = cfg.WarnEventThreshold
	fc.MaxTouchedRows = cfg.MaxTouchedRows
	fc.MaxChangeBytes = cfg.MaxChangeBytes
	// The DIVISOR, not the raw field: effectiveParallelism clamps to
	// len(cfg.Tables), so a single-table run is not divided by a parallelism it
	// can never reach.
	fc.Parallelism = effectiveParallelism(cfg)
	fc.RemediationHint = cfg.RemediationHint
	return fc
}

// remediationOrDefault falls back to the attended-CLI wording. Callers on a
// surface that registers none of these flags set FullTableConfig.RemediationHint
// instead; see the field's doc for why naming an absent flag is a defect.
func remediationOrDefault(remediation string) string {
	if remediation != "" {
		return remediation
	}
	return "narrow the window with a later --at or a fresher baseline snapshot, lower --parallelism, or raise/silence " +
		"via --warn-event-threshold / BINTRAIL_RECONSTRUCT_WARN_EVENTS (0 disables)"
}

// Refusal classes a caller can act on without parsing error text. Every
// full-table refusal that a REFRESH loop needs to report distinctly wraps one of
// these; anything else is an ordinary failure.
//
// They exist for `bintrail baseline refresh`, which must tell an operator WHY a
// table could not be refreshed — "the events are gone" and "the table changed
// shape" have completely different remedies — without the summary code
// string-matching messages that are free to be reworded.
var (
	// ErrCaptureGap: the fold window spans a permanent capture loss (or an
	// index that cannot rule one out). Remedy: --allow-gaps to accept a
	// knowingly-incomplete result, or a fresh dump.
	ErrCaptureGap = errors.New("capture gap in the reconstruction window")
	// ErrSchemaChanged: the table's shape moved between the baseline and the
	// target — an ALTER, a destructive DDL, or delta events disagreeing with
	// the baseline's columns. Remedy: a real re-dump; no flag helps.
	ErrSchemaChanged = errors.New("schema changed since the baseline")
	// ErrTouchedRowBudget: the window changes more distinct rows than the
	// caller's MaxTouchedRows lets one update rebuild (#1107): past it on the
	// binlog-only fallback, or past it in one on-disk group of a baseline merge.
	// Remedy: a full backup, which streams the table instead of holding its
	// changes.
	ErrTouchedRowBudget = errors.New("too many changed rows to build this from the recorded changes")
)

// TableFailure is one table's refusal, kept separate from the joined error so a
// caller can classify and report per table.
type TableFailure struct {
	Schema string
	Table  string
	Err    error
}

// ReconstructTablesDetailed is ReconstructTables plus the per-table failures.
//
// ReconstructTables joins every failure into one error, which is right for a
// command that either produces a dump or doesn't. A refresh has to render a
// per-table verdict — refreshed / refused-gap / refused-ddl — so it needs the
// failures apart, classifiable against the sentinels above. The run semantics
// are identical, including all-or-nothing publication: any failure leaves the
// snapshot directory marked _INCOMPLETE and therefore undiscoverable.
func ReconstructTablesDetailed(ctx context.Context, cfg FullTableConfig) ([]*TableReport, []TableFailure, error) {
	var failures []TableFailure
	reports, err := reconstructTables(ctx, cfg, &failures)
	return reports, failures, err
}

// ReconstructTables runs ReconstructTable concurrently for every entry in
// cfg.Tables, sharing a single *sql.DB + *query.Engine + *metadata.Resolver.
// Returns the list of reports in arbitrary order plus a joined error
// containing every per-table failure (via errors.Join).
func ReconstructTables(ctx context.Context, cfg FullTableConfig) ([]*TableReport, error) {
	return reconstructTables(ctx, cfg, nil)
}

// foldOneTable is ReconstructTable behind a seam, so a test can make ONE
// table's fold panic. The fan-out goroutine below is only reachable with a
// live index and a schema snapshot, and the panic it has to survive comes from
// deep inside a real fold (DuckDB over customer Parquet), which no fixture can
// stage on demand. Written by tests only; production never reassigns it.
var foldOneTable = ReconstructTable

// afterAdoptionHook, nil outside tests, runs in a table's run right after it
// took its base from a stage, so a test can fail the run there.
var afterAdoptionHook func(schema, table string)

// recoverTableFold turns a panic in one table's fold into that table's
// FAILURE, instead of letting it end the process.
//
// recover() is per-goroutine, so the guard consoleapp puts on its four
// baseline job goroutines cannot reach here: this is a CHILD goroutine, and a
// panic in it kills the process however well the parent is guarded. That
// matters because under `bintrail-console watch` the process that runs this
// fold is also the capture plane, and this is the surface #1472 named. The
// fold decodes a customer's own Parquet through DuckDB, with column types that
// came from their CREATE TABLE.
//
// It is a failure, not a swallow. The panic is logged at error level WITH the
// stack, which is where the diagnosis now lives since the process no longer
// dies printing it, and the table is recorded in BOTH sinks its ordinary error
// path uses. So it flows on as an ordinary per-table failure: the joined error
// fails the run, the completeness marker stays _INCOMPLETE, nothing is
// published, and the caller's own reporting (a run history row, a refusal
// count, a non-zero exit) happens exactly as it would for any other bad table.
// The CLI keeps everything it had: it exits non-zero and the stack is in the
// log, rather than on stderr from a dying process.
//
// One table's crash does not stop its siblings, which is deliberate: they are
// independent folds, and the run is failing as a whole anyway.
//
// mu must be the mutex guarding errs and failures. failures may be nil (the
// ReconstructTables entry point passes none); errs never is.
func recoverTableFold(schema, table string, mu *sync.Mutex, errs *[]error, failures *[]TableFailure) {
	r := recover()
	if r == nil {
		return
	}
	slog.Error("full-table reconstruct hit an internal error on one table; the other tables continue and "+
		"the run will fail without publishing. Please report this with the stack recorded here.",
		"schema", schema, "table", table, "panic", r, "stack", string(debug.Stack()))
	err := fmt.Errorf("%s.%s: internal error: %v", schema, table, r)
	// A panic after a stage was adopted carries the stage's failure
	// (guardAdoption): kept in the chain, so a job that stages rewrites reads
	// it.
	if pe, ok := r.(error); ok {
		var ae *StagedAdoptionError
		if errors.As(pe, &ae) {
			err = fmt.Errorf("%s.%s: internal error: %w", schema, table, pe)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	*errs = append(*errs, err)
	if failures != nil {
		*failures = append(*failures, TableFailure{Schema: schema, Table: table, Err: err})
	}
}

// reconstructTables is the implementation both entry points share. failures, when
// non-nil, collects each per-table error alongside the joined one.
func reconstructTables(ctx context.Context, cfg FullTableConfig, failures *[]TableFailure) ([]*TableReport, error) {
	if cfg.IndexDSN == "" {
		return nil, errors.New("FullTableConfig: IndexDSN is required")
	}
	if cfg.BaselineSrc == "" {
		return nil, errors.New("FullTableConfig: BaselineSrc is required")
	}
	if len(cfg.Tables) == 0 {
		return nil, errors.New("FullTableConfig: at least one table is required")
	}
	if cfg.OutputDir == "" {
		return nil, errors.New("FullTableConfig: OutputDir is required")
	}
	if cfg.At.IsZero() {
		cfg.At = time.Now().UTC()
	}
	if cfg.Parallelism <= 0 {
		cfg.Parallelism = runtime.NumCPU()
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = 256 << 20
	}
	if cfg.OutputFormat == "" {
		cfg.OutputFormat = OutputFormatMydumper
	}
	if cfg.OutputFormat != OutputFormatMydumper && cfg.OutputFormat != OutputFormatParquet && cfg.OutputFormat != OutputFormatPsql {
		return nil, fmt.Errorf("FullTableConfig: unknown OutputFormat %q (want %q, %q or %q)",
			cfg.OutputFormat, OutputFormatMydumper, OutputFormatParquet, OutputFormatPsql)
	}
	parquetMode := cfg.OutputFormat == OutputFormatParquet
	psqlMode := cfg.OutputFormat == OutputFormatPsql
	if why := stagedRootIgnored(cfg); why != "" {
		slog.Warn("staged rewrites are not looked for in this run: "+why,
			"staged_root", cfg.StagedRoot)
	}

	// The checks that need nothing but the configuration come first, before
	// anything on disk changes (#2684): a run refused by one of them leaves
	// the output folder as it found it. Every entry is checked before any
	// table starts: a bad one found mid-loop returned while the tables before
	// it were still folding.
	for _, entry := range cfg.Tables {
		if _, _, ok := splitSchemaTable(entry); !ok {
			return nil, fmt.Errorf("invalid --tables entry %q: must be schema.table", entry)
		}
	}
	if psqlMode {
		if err := pgFileCollisions(cfg.Tables); err != nil {
			return nil, err
		}
	}
	if err := checkBaselineOverrides(ctx, cfg); err != nil {
		return nil, err
	}
	// A dump folder's earlier files are removed before any table is looked
	// up (removeTableLeftovers below), and the lookup is what reads the
	// snapshot location, per table. A location that cannot be read at all (a
	// typo, a bucket that does not exist) would remove the earlier dump and
	// then fail every table, so it is read once here. An empty one passes:
	// every table is then refused for having no snapshot.
	if !parquetMode {
		if err := checkSnapshotLocation(ctx, cfg.BaselineSrc); err != nil {
			return nil, err
		}
	}

	if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
		return nil, fmt.Errorf("create output dir: %w", err)
	}

	// In Parquet mode the files land in a per-snapshot subdirectory of the
	// baselines root, not in OutputDir itself, and it is THAT directory whose
	// completeness marker discovery reads (#467). Everything below therefore
	// operates on markerDir rather than cfg.OutputDir.
	markerDir := cfg.OutputDir
	if parquetMode {
		cfg.snapshotDir = filepath.Join(cfg.OutputDir, SnapshotDirName(cfg.At))
		// Refuse rather than merge into an existing snapshot directory. Unlike a
		// reconstruct output dir — an operator-chosen path that is routinely
		// re-run into, which markRunIncomplete handles by clearing the stale
		// marker — a snapshot directory is identified by its timestamp and is
		// meant to be written once. Two runs sharing one (same --at, or two
		// refreshes inside the same second) would interleave table files from
		// different folds under a single anchor, and the second run's _SUCCESS
		// would publish the mixture as one coherent snapshot.
		//
		// The exception is a directory holding NOTHING BUT the _INCOMPLETE
		// marker: that is a previous run of this exact target that published
		// nothing, so there is no data to interleave. Refusing it would make the
		// most ordinary recovery impossible — fix the problem the run reported,
		// retry the same --at, and be told the directory is in the way.
		leftover, err := snapshotDirLeftovers(cfg.snapshotDir)
		if err != nil {
			return nil, err
		}
		if len(leftover) > 0 {
			return nil, fmt.Errorf("snapshot directory %s already holds %s; "+
				"a baseline snapshot is written once — remove it, or target a different instant with --at",
				cfg.snapshotDir, strings.Join(leftover, ", "))
		}
		if err := os.MkdirAll(cfg.snapshotDir, 0o755); err != nil {
			return nil, fmt.Errorf("create snapshot directory %s: %w", cfg.snapshotDir, err)
		}
		markerDir = cfg.snapshotDir
	}
	keepDeleted := cfg.KeepDeletedRows && parquetMode
	if keepDeleted {
		sweepKeptStaging(ctx, cfg.OutputDir, filepath.Base(cfg.snapshotDir))
		cfg.keptSoFar = keptSoFar(cfg.OutputDir)
	}

	// Crash-safety completeness marker (#842): flag the output dir _INCOMPLETE
	// before any table is written, and only replace it with _SUCCESS once every
	// table has converted without error (see finalizeCompletenessMarker below).
	// Without this, an OOM-killed (or otherwise uncatchably killed) run leaves
	// finished tables' data + schema files on disk with no signal that other
	// requested tables are missing — a dump that looks complete but silently
	// isn't. Reuses the exact marker convention `bintrail baseline` established
	// for the same failure mode (#467, internal/baseline/marker.go) rather than
	// inventing a second one, so any future consumer of reconstruct's output
	// dir can check completeness the same way. The write is FATAL, mirroring
	// baseline.go: proceeding without the crash-safety net deployed and then
	// dying uncatchably mid-run would leave a markerless partial dump that the
	// marker-absent-is-complete legacy-compat rule reads as complete.
	//
	// For a dump folder (mydumper, psql) the marker is written further down,
	// after every check that can refuse the run before a table starts: that
	// folder may hold a complete dump of an earlier run, and a run refused up
	// front must leave it complete (#2684). A Parquet snapshot directory is
	// new, so it is marked as soon as it exists: left without a marker, an
	// empty one would read as a complete legacy snapshot.
	if parquetMode {
		if err := markRunIncomplete(markerDir); err != nil {
			return nil, fmt.Errorf("could not write incomplete-dump marker in %s (refusing to reconstruct without the crash-safety marker): %w", markerDir, err)
		}
	}

	db, err := config.Connect(cfg.IndexDSN)
	if err != nil {
		return nil, fmt.Errorf("connect to index DB: %w", err)
	}
	defer db.Close()
	// Give per-table goroutines enough connections for concurrent fetches.
	db.SetMaxOpenConns(2 * cfg.Parallelism)

	// Run the idempotent schema migration before NewResolver. NewResolver
	// reads schema_snapshots.column_type (added in #212), and pre-upgrade
	// databases where EnsureSchema hasn't been called from some other
	// command yet would fail with Error 1054: Unknown column 'column_type'.
	// Every other consumer of NewResolver runs EnsureSchema first; doing it
	// at the library boundary here means library callers (not just the CLI)
	// also get the migration automatically.
	if err := indexer.EnsureSchema(db); err != nil {
		return nil, indexer.WrapSchemaMigrationErr(err)
	}

	// Who signs the snapshot (#1762). Read before the fold so a run that
	// cannot learn it says so up front; the run goes on and publishes
	// unsigned, because a signature is never a condition for a snapshot.
	if parquetMode && strings.TrimSpace(cfg.WriterID) == "" {
		id, err := serverid.SnapshotWriterID(ctx, db)
		if err != nil {
			slog.Warn("could not read this index's bintrail_id, so the snapshot is published unsigned and takes no part in noticing two writers on one snapshot location",
				"error", err)
		}
		cfg.WriterID = id
	}

	// Derive DBName for the query planner.
	var dbName, indexAddr string
	if dsnCfg, perr := mysqldriver.ParseDSN(cfg.IndexDSN); perr == nil {
		dbName, indexAddr = dsnCfg.DBName, dsnCfg.Addr
	}

	// Load schema resolver once (latest snapshot). All PK encoding goes
	// through event.BuildPKValues with the resolver's ColumnMetas so the
	// keys are byte-identical to what the indexer stored in pk_values.
	// A PostgreSQL stream writes one schema snapshot per table, so the latest
	// snapshot alone describes one table (#1596).
	flavor := query.SourceFlavor(db)
	pgSource := flavor == "postgres"
	if psqlMode && !pgSource {
		return nil, ErrPsqlNeedsPostgres
	}
	// A PostgreSQL run reads its shapes after its end, below (#3610): capture
	// writes a table's shape before its rows, so every row up to the end then
	// has its shape in what is read.
	pgRunFirst := (parquetMode || psqlMode) && pgSource
	indexKey := indexAddr + "/" + dbName
	var resolver *metadata.Resolver
	if !pgRunFirst {
		if resolver, err = loadRunResolver(db, flavor, pgSource, indexKey); err != nil {
			return nil, err
		}
	}

	engine := query.New(db)

	// Resolve the snapshot's binlog cut ONCE for the whole run, before any table
	// is folded. One index database tracks one source, so a single coordinate is
	// the right anchor for every table this run FOLDS, and resolving it per table
	// would anchor tables that were folded together at different points for no
	// reason.
	//
	// A snapshot can nonetheless hold mixed anchors, and that is deliberate
	// rather than a hole: a table with no events in the window is published by
	// carrying its previous file forward, keeping its own older anchor, which
	// still points exactly where ITS deltas resume. Discovery is unaffected
	// because it dates a snapshot by its directory name, never by a footer. Any
	// reader that treats one table's anchor as the snapshot's will be wrong for
	// such a table; see carryForward.
	//
	// The cut also bounds every table's fetch (Options.UntilPos below), so it
	// must be pinned before the first fetch: reading it afterwards would anchor
	// the snapshot at a coordinate later than the events it actually folded, and
	// the next refresh would skip everything in between.
	if pgRunFirst {
		// PostgreSQL (#1596): the run's end, read once, by LSN. None of the
		// MySQL marks below: they are binlog coordinates.
		run, err := resolvePGRefreshRunEnd(ctx, db, cfg.At)
		if err != nil {
			return nil, err
		}
		run.shapes = &pgRunShapes{}
		run.indexKey = indexKey
		cfg.pgRun = &run
		if resolver, err = loadRunResolver(db, flavor, pgSource, indexKey); err != nil {
			return nil, err
		}
		// Capture behind the point: the snapshot holds the tables as of the
		// newest change the index has, under the point's name. The next fold
		// applies what capture delivers later (pgRunEnd.foldedDeltaSince);
		// this file alone does not hold it.
		if lag := run.lagBehind(); lag > PGDeltaMargin {
			slog.Warn("capture is behind the requested point: the snapshot holds the tables as of the newest change the index has; "+
				"changes committed after it reach the next refresh, not this snapshot",
				"at", cfg.At.UTC().Format(time.RFC3339), "newest_change", run.newestAt.UTC().Format(time.RFC3339), "behind", lag.Round(time.Second).String())
		}
	} else if parquetMode {
		// The DDL mark first: every table's check below reads schema_changes
		// after it, so every row up to it is one those checks placed.
		cfg.ddlMark = readRunDDLMark(ctx, db)
		mark := readRunEventMark(ctx, db)
		resolve := resolveRefreshCut
		if len(cfg.BaselineOverride) > 0 {
			// A run with a read of some tables (#2640): see resolveCutPastCapture.
			resolve = func(ctx context.Context, db *sql.DB, at time.Time) (*query.BinlogPos, uint64, error) {
				return resolveCutPastCapture(ctx, db, at, true)
			}
		} else if columnAlterAwaitsCut(ctx, db, cfg.At) {
			// A column change the update can apply, recorded past the
			// newest row change (#3749): see resolveCutPastAlter.
			resolve = resolveCutPastAlter
		}
		cut, cutID, cutErr := resolve(ctx, db, cfg.At)
		if cutErr != nil {
			return nil, cutErr
		}
		cfg.cut, cfg.cutEventID = cut, cutID
		cfg.eventMark = encodeMark(markAtOrBefore(ctx, db, mark, cut))
		// Read AFTER the cut, for every table of the run: each fetch below is
		// bounded above by the cut, so everything it may return was indexed
		// before this read and is in the picture (#2138, query.PartitionHeads).
		if cfg.heads, err = query.LoadPartitionHeads(ctx, db); err != nil {
			return nil, fmt.Errorf("cannot tell how far back the changes after each table's snapshot reach: %w", err)
		}
		if cut == nil {
			slog.Warn("index holds no events; the emitted snapshot will carry its source baseline's coordinates unchanged",
				"at", cfg.At.UTC().Format(time.RFC3339))
		} else {
			slog.Info("snapshot anchored", "binlog_file", cut.File, "binlog_pos", cut.Pos,
				"at", cfg.At.UTC().Format(time.RFC3339))
		}
		cfg.schemaAt, cfg.schemaAtTime = schemaSnapshotAt(db, cfg.At, resolver)
	}

	// The cut each table was last checked through, for the archives (#2152).
	// Not on an index `bintrail index` also wrote: there a row with an old
	// position can be indexed after the refresh that published the snapshot,
	// so that refresh's cut says nothing about it.
	// A read that fails refuses the run: guessing either way would be wrong
	// (yes reads every recent archive for nothing, no can skip one that holds
	// a change the snapshot has not seen).
	backfilled, err := query.IndexBackfilled(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("cannot tell which archives each table must read: %w", err)
	}
	if backfilled {
		backfilledArchivesWarned.Do(func() {
			slog.Warn("`bintrail index` also wrote into this index, so a snapshot update cannot skip an archive by the position the previous update searched through; " +
				"each table reads every archive written since its snapshot that holds a change after the table's own position, which on a table with no changes is every archive rotation writes between two updates")
		})
	}
	cfg.archiveCuts = newArchiveCuts(backfilled)
	// Whether a window may be read by id (#3497): a MySQL index only a stream
	// wrote, the same condition the event mark is stamped under
	// (ReadStreamEventMark). A read that fails leaves it off, which reads by
	// position as before.
	if parquetMode && !pgSource && !backfilled && cfg.cutEventID > 0 {
		captured, cerr := query.StreamCaptured(ctx, db)
		cfg.idOrder = cerr == nil && captured
	}

	// Resolve archive sources once — the same set is used for every table.
	archSources, archErr := query.ResolveArchiveSources(ctx, db)
	if archErr != nil {
		if !cfg.AllowGaps {
			return nil, fmt.Errorf("resolve archive sources, cannot verify coverage: %w", archErr)
		}
		slog.Warn("archive source discovery failed; proceeding without archives", "error", archErr)
	}
	cfg.archivesChecked = runChecksArchives(backfilled, cfg.AllowGaps, archErr)

	// Report slice is protected by a mutex for the parallel goroutines.
	reports := make([]*TableReport, 0, len(cfg.Tables))
	var (
		mu   sync.Mutex
		errs []error
	)

	sem := make(chan struct{}, cfg.Parallelism)
	var wg sync.WaitGroup

	// A dump folder changes only now, after every check that can refuse the
	// run before a table starts (the configuration, the snapshot location,
	// the index and its schema), so a run refused up front leaves it as it
	// found it, markers included. First the marker, so a run killed while it
	// removes still leaves the folder marked; then the earlier run's files of
	// these tables. See leftovers.go.
	if !parquetMode {
		if err := markRunIncomplete(markerDir); err != nil {
			return nil, fmt.Errorf("could not write incomplete-dump marker in %s (refusing to reconstruct without the crash-safety marker): %w", markerDir, err)
		}
		left, err := removeTableLeftovers(cfg.OutputDir, cfg.OutputFormat, cfg.Tables)
		if err != nil {
			return nil, err
		}
		logTableLeftovers(left)
	}
	for _, entry := range cfg.Tables {
		schema, table, _ := splitSchemaTable(entry)
		if parquetMode && !pgSource {
			if reason, ok := resolver.ExclusionReason(schema, table); ok && metadata.IsExtensionTypeReason(reason) {
				// Under mu: the tables before this one are already folding, and
				// their goroutines append to reports under it.
				rep := leftOutReport(schema, table, reason)
				mu.Lock()
				reports = append(reports, rep)
				mu.Unlock()
				continue
			}
		}
		wg.Add(1)
		go func(schema, table string) {
			defer wg.Done()
			// Registered AFTER wg.Done so it runs BEFORE it: the parent reads
			// errs/failures once wg.Wait returns, and appending after that
			// would be a data race.
			defer recoverTableFold(schema, table, &mu, &errs, failures)
			sem <- struct{}{}
			defer func() { <-sem }()

			if ctx.Err() != nil {
				return
			}

			rep, err := foldOneTable(ctx, cfg, schema, table, db, engine, archSources, resolver, dbName)
			mu.Lock()
			defer mu.Unlock()
			if err != nil && parquetMode && errors.Is(err, ErrExtensionType) {
				// Refused by the fold before anything of the table was written
				// (extensionRowGuard): left out, like a table capture leaves out.
				reports = append(reports, leftOutReport(schema, table, err.Error()))
				return
			}
			if err != nil {
				slog.Error("full-table reconstruct failed",
					"schema", schema, "table", table, "error", err)
				errs = append(errs, fmt.Errorf("%s.%s: %w", schema, table, err))
				if failures != nil {
					*failures = append(*failures, TableFailure{Schema: schema, Table: table, Err: err})
				}
				return
			}
			reports = append(reports, rep)
		}(schema, table)
	}
	wg.Wait()

	// Write the shared metadata file once after every table completes.
	// We use the metadata from the FIRST reconstructed table — all tables
	// share the same baseline set, so their positions should agree. If a
	// user somehow reconstructs tables from baselines of different ages,
	// the metadata file will reflect the first one and the rest will log
	// a warning in ReconstructTable itself.
	//
	// Under another name when the folder holds a table myloader cannot read
	// (#3545): its schema file has no CREATE TABLE, so myloader would load its
	// rows into whatever table of that name is there, mixing the past into a
	// live table. With no file named "metadata" myloader refuses the whole
	// folder ("not a mydumper backup"); the mysql client still loads it file
	// by file, and `bintrail baseline` reads baseline.HeldBackMetadataFile.
	// The folder is read as it is now, tables of earlier runs included, and
	// the file an earlier run left under the other name is removed.
	metaName, staleName := "metadata", baseline.HeldBackMetadataFile
	if cfg.OutputFormat == OutputFormatMydumper {
		unreadable, uerr := schemaFilesMyloaderCannotRead(cfg.OutputDir)
		switch {
		case uerr != nil:
			slog.Error("could not read the output folder's schema files; the metadata file is written as "+
				baseline.HeldBackMetadataFile+" so that myloader refuses the folder", "error", uerr)
			errs = append(errs, fmt.Errorf("read the schema files of %s: %w", cfg.OutputDir, uerr))
			metaName, staleName = staleName, metaName
		case len(unreadable) > 0:
			slog.Warn("the folder holds a table whose schema file has no definition a loader can read, so the metadata file "+
				"is written as "+baseline.HeldBackMetadataFile+" and myloader refuses the folder; load it with the mysql client, "+
				"after creating those tables yourself",
				"tables", strings.Join(unreadable, ", "))
			metaName, staleName = staleName, metaName
		}
		if err := os.Remove(filepath.Join(cfg.OutputDir, staleName)); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove the %s file an earlier run left in %s: %w", staleName, cfg.OutputDir, err))
		}
	}
	if len(reports) > 0 && cfg.OutputFormat == OutputFormatMydumper {
		// Pick the first report that actually produced output files from a
		// real baseline (skip tables that had no baseline: an empty report,
		// or a #766 binlog-only report — neither has baseline GTID/binlog
		// coordinates to embed in the metadata file).
		var metaReport *TableReport
		for _, r := range reports {
			if len(r.Files) > 0 && !r.BinlogOnly {
				metaReport = r
				break
			}
		}
		if metaReport != nil {
			tableName := metaReport.Schema + "." + metaReport.Table
			baselinePath, _, _, perr := FindBaseline(ctx, cfg.BaselineSrc, metaReport.Schema, metaReport.Table, cfg.At)
			if perr == nil {
				bmeta, merr := baseline.ReadParquetMetadataAny(ctx, baselinePath)
				if merr == nil {
					if err := writeMetadataFileNamed(cfg.OutputDir, metaName, cfg.At,
						bmeta.GTIDSet, bmeta.BinlogFile, bmeta.BinlogPos); err != nil {
						// FATAL to the run's completeness, not just a slog.Warn (#842):
						// #842 itself calls the absent metadata file "the only hint" that
						// an otherwise-complete-looking output dir is missing something —
						// a dir marked _SUCCESS but missing `metadata` is a smaller
						// instance of the exact silent-partial the completeness marker
						// exists to close. Fold into errs so finalizeCompletenessMarker
						// leaves _INCOMPLETE in place and the error surfaces to the CLI,
						// even though every individual table converted cleanly.
						slog.Error("could not write metadata file; run will not be marked complete", "error", err)
						errs = append(errs, fmt.Errorf("write metadata file: %w", err))
					}
				} else {
					slog.Error("could not read baseline metadata for metadata file; run will not be marked complete",
						"table", tableName, "error", merr)
					errs = append(errs, fmt.Errorf("read baseline metadata for metadata file (table %s): %w", tableName, merr))
				}
			} else {
				slog.Error("could not find baseline for metadata file; run will not be marked complete",
					"table", tableName, "error", perr)
				errs = append(errs, fmt.Errorf("find baseline for metadata file (table %s): %w", tableName, perr))
			}
		} else {
			// NOT an error: every reconstructed table is legitimately baseline-less
			// (e.g. a single-table run that hit the #766 binlog-only fallback) — the
			// metadata file's absence is correctly documented behavior here, not a
			// silent gap, so this must not block _SUCCESS.
			slog.Warn("no reconstructed table has a real baseline (all empty or binlog-only); metadata file not written")
		}
	}

	// A Parquet snapshot carries an at-rest integrity manifest (#636), written
	// before the _SUCCESS marker so a complete snapshot ALWAYS has its checksums
	// — identical ordering and identical fatality to baseline.Run, because a
	// complete-but-manifestless snapshot is indistinguishable at read time from a
	// legacy one and silently forfeits corruption detection. Only attempted when
	// the run is otherwise clean; a failed run stays _INCOMPLETE and needs no
	// manifest.
	if parquetMode && ctx.Err() == nil && len(errs) == 0 {
		// How far each table has been checked through the archives (#2152).
		// A record that cannot be written leaves the next refresh without
		// it: that refresh then reads more archives, never fewer.
		if err := cfg.archiveCuts.write(cfg.snapshotDir); err != nil {
			slog.Warn("could not record how far each table was checked through the archives; the next refresh of this snapshot will read more archives",
				"snapshot", cfg.snapshotDir, "error", err)
		}
		// PostgreSQL only (pgruncut.go); a MySQL run has no pgRun.
		if err := cfg.pgRun.writeCut(cfg.snapshotDir); err != nil {
			slog.Warn("could not record where this snapshot update ended; in fresh mode, the tails of the tables it carried forward are built again from the start",
				"snapshot", cfg.snapshotDir, "error", err)
		}
		baseline.SignSnapshot(cfg.snapshotDir, cfg.WriterID)
		carryViewsSkipped(ctx, cfg.snapshotDir, reports)
		st, err := manifestWriter(cfg.snapshotDir, manifestPriorDirs(reports))
		if err != nil {
			errs = append(errs, fmt.Errorf("snapshot complete but could not write integrity manifest: %w", err))
		} else {
			slog.Info("integrity manifest written", "snapshot", cfg.snapshotDir,
				"files_hashed", st.Hashed, "files_reused", st.Reused)
		}
	}

	if err := finalizeCompletenessMarker(markerDir, ctx.Err(), errs); err != nil {
		if keepDeleted {
			discardKeptStaging(cfg.OutputDir, filepath.Base(cfg.snapshotDir))
		}
		return reports, err
	}
	if keepDeleted {
		// After the marker: the rows are committed only for a snapshot that
		// is complete. A failure here leaves them staged, and the next run
		// commits them (sweepKeptStaging).
		n, kerr := commitKeptRows(ctx, cfg.OutputDir, filepath.Base(cfg.snapshotDir), func() error {
			mark := ""
			if cfg.idOrder {
				mark = cfg.eventMark
			}
			return recordKeptCoverage(cfg.OutputDir, reports, cfg.At, mark)
		})
		if kerr != nil {
			slog.Warn("the snapshot is complete, but the rows it deleted could not be moved beside the earlier kept rows; the next update tries again",
				"snapshot", cfg.snapshotDir, "error", kerr)
		} else if n > 0 {
			slog.Info("kept the rows this update deleted", "snapshot", cfg.snapshotDir, "rows", n)
		}
	}
	return reports, nil
}

// manifestWriter is baselineintegrity.WriteManifestFrom behind a variable so
// a test can see what a run reused (#1717).
var manifestWriter = baselineintegrity.WriteManifestFrom

// localSnapshotDir is the snapshot directory a local table file lives in
// (<snapshot>/<schema>/<table>.parquet), "" for an S3 path or no path.
func localSnapshotDir(tablePath string) string {
	if tablePath == "" || strings.HasPrefix(tablePath, "s3://") {
		return ""
	}
	return filepath.Dir(filepath.Dir(tablePath))
}

// manifestPriorDirs lists, in report order and without repeats, the local
// snapshot directories this run's tables were read from: the places its
// linked-forward files come from, whose manifests can vouch for them.
func manifestPriorDirs(reports []*TableReport) []string {
	var out []string
	seen := map[string]bool{}
	for _, r := range reports {
		if r == nil || r.SourceSnapshotDir == "" || seen[r.SourceSnapshotDir] {
			continue
		}
		seen[r.SourceSnapshotDir] = true
		out = append(out, r.SourceSnapshotDir)
	}
	return out
}

// snapshotDirLeftovers lists what an existing snapshot directory holds that a
// new run must not write alongside. An absent directory, or one holding only the
// _INCOMPLETE marker a previous failed run left, yields nothing — see the caller
// for why that exception is load-bearing.
func snapshotDirLeftovers(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("inspect snapshot directory %s: %w", dir, err)
	}
	var out []string
	for _, e := range entries {
		if e.Name() == baseline.IncompleteMarker {
			continue
		}
		out = append(out, e.Name())
	}
	return out, nil
}

// markRunIncomplete stamps outputDir _INCOMPLETE for a NEW reconstruct run
// (#842), removing any stale _SUCCESS a PREVIOUS, successful run into the
// same dir left behind first. This matters specifically because reconstruct's
// OutputDir — unlike a `bintrail baseline` snapshot dir, which is always a
// fresh <output>/<timestamp>/ — is an operator-chosen path that is routinely
// REUSED across runs (e.g. re-running with a later --at). baseline.SnapshotComplete
// checks _SUCCESS first and returns true regardless of _INCOMPLETE, so without
// this removal a stale _SUCCESS from run 1 would keep masking run 2 as
// complete even after run 2 gets OOM-killed mid-way — the exact silent-partial
// this marker exists to close, still open on the single most ordinary re-run
// path.
//
// The removal is FATAL (see the code below): a surviving _SUCCESS means the
// crash-safety net for THIS run did not deploy — SnapshotComplete would keep
// reading this run as complete even after an interrupted, partial retry —
// which is exactly as much a failed-to-deploy net as a missing _INCOMPLETE
// write would be. Proceeding anyway risks the silent-partial this whole
// marker exists to close, so this stays fatal like the _INCOMPLETE write
// immediately below it; do not soften it to a log-and-continue.
func markRunIncomplete(outputDir string) error {
	// FATAL, same stance as the _INCOMPLETE write below: SnapshotComplete
	// checks _SUCCESS FIRST, so a stale one left in place is just as much a
	// crash-safety net that failed to deploy as a missing _INCOMPLETE would
	// be — proceeding anyway risks the exact silent-partial this marker
	// exists to close.
	if err := os.Remove(filepath.Join(outputDir, baseline.SuccessMarker)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("could not remove stale %s marker from a prior run in %s (refusing to reconstruct with a completeness marker that could mask this run's own incomplete output): %w", baseline.SuccessMarker, outputDir, err)
	}
	// The list of tables an earlier run wrote from changes alone describes
	// that run's files, not this one's.
	if err := baseline.RemoveChangesOnlyMarker(outputDir); err != nil {
		return err
	}
	return baseline.WriteIncompleteMarker(outputDir)
}

// finalizeCompletenessMarker decides and writes the terminal #842 completeness
// marker for a ReconstructTables run's output dir: _SUCCESS when the run
// finished with no per-table errors and was not cancelled, otherwise the
// _INCOMPLETE marker ReconstructTables wrote before the run started is left in
// place (this function writes nothing in that branch) and the triggering
// error(s) are returned joined. Split out from ReconstructTables so the marker
// decision is unit-testable without a live index DB.
//
//   - cancelErr must be ctx.Err(): a cancelled run's per-table goroutines
//     return early WITHOUT recording an error (see the ctx.Err() check inside
//     the per-table goroutine in ReconstructTables), so an empty tableErrs
//     alone is not proof every table converted.
//   - tableErrs is every per-table failure collected by ReconstructTables.
//   - Both are joined into one returned error (via errors.Join, which
//     surfaces every wrapped error, not just the first) rather than cancelErr
//     alone winning: a table that genuinely failed before a Ctrl-C landed
//     must stay visible on the returned error / CLI exit status, not just in
//     the logs each per-table failure already went to individually.
//
// (Before this function existed, a cancelled run with an EMPTY tableErrs
// silently returned nil — success — even though the run never finished; that
// was a real pre-existing bug this refactor also fixes, not just the marker
// itself.)
func finalizeCompletenessMarker(outputDir string, cancelErr error, tableErrs []error) error {
	// errors.Join discards nil inputs and returns nil only when EVERY input is
	// nil, so this single call covers all three cases: cancelled-only,
	// per-table-errors-only, both (a table failed before the cancellation was
	// observed — those failures must not go invisible, log-only, behind the
	// cancellation error), and neither (falls through to the _SUCCESS write
	// below). errors.Is/As on the result still finds cancelErr and each
	// individual tableErrs entry.
	if joined := errors.Join(cancelErr, errors.Join(tableErrs...)); joined != nil {
		return joined
	}
	if err := baseline.CompleteSnapshot(outputDir); err != nil {
		if errors.Is(err, baseline.ErrIncompleteMarkerVanished) {
			return err
		}
		// The dump is complete on disk but unmarked; without _SUCCESS (and
		// absent _INCOMPLETE, which this branch would have just removed) it is
		// STILL treated as complete by the legacy-compat default, so this is a
		// degraded-observability failure, not a data one — mirrors baseline.go's
		// own WriteSuccessMarker error handling. Fail loud so the operator can
		// re-run rather than silently ship a dump that never got explicitly
		// confirmed complete.
		return fmt.Errorf("reconstruct complete but could not write %s marker: %w", baseline.SuccessMarker, err)
	}
	return nil
}

// ReconstructTable is the per-table worker. Safe to call concurrently with
// other ReconstructTable invocations that share the same db / engine /
// archSources / resolver.
func ReconstructTable(
	ctx context.Context,
	cfg FullTableConfig,
	schema, table string,
	db *sql.DB,
	engine *query.Engine,
	archSources []string,
	resolver *metadata.Resolver,
	dbName string,
) (_ *TableReport, retErr error) {
	start := time.Now()
	rep := newTableReport(schema, table)

	// ── 1. Find the baseline snapshot ──────────────────────────────────────
	// FindBaseline already logs a stale-fallback warning (#466) server-side.
	// Held against the cleanup of any process until this table is written
	// (#2675): `bintrail reconstruct` is a process of its own.
	//
	// A table read again alone (#2640) is folded from that read instead, and
	// the snapshot is not looked up: a refusal of the read must never end in
	// a fold from the snapshot it replaces.
	override, overridden, err := baselineOverrideFor(ctx, cfg, schema, table)
	if err != nil {
		return nil, err
	}
	var (
		baselinePath    string
		snapshotTime    time.Time
		releaseBaseline = func() {}
	)
	if overridden {
		baselinePath, snapshotTime = override.path, override.at
		// The manifest writer may take the file's digest from the read's own
		// manifest. SourceSnapshot stays empty: the skipped views are carried
		// from the newest snapshot the run's tables came from
		// (carryViewsSkipped), and a read of some tables is not a snapshot
		// that looked for views.
		rep.SourceSnapshotDir = override.dir
		slog.Info("table folded from a read of its own instead of its snapshot",
			"schema", schema, "table", table, "path", baselinePath, "read_at", snapshotTime.UTC().Format(time.RFC3339))
	} else {
		baselinePath, snapshotTime, _, releaseBaseline, err = FindBaselineHeld(ctx, cfg.BaselineSrc, schema, table, cfg.At)
		if err == nil {
			rep.SourceSnapshotDir = localSnapshotDir(baselinePath)
			rep.SourceSnapshot = snapshotOfTable(baselinePath)
		}
	}
	defer releaseBaseline()
	if err != nil {
		if !errors.Is(err, ErrNoBaseline) {
			return nil, fmt.Errorf("find baseline: %w", err)
		}
		// With no baseline found the LSN anchor is unavailable, so detect PG by
		// the recorded source flavor and refuse here too: otherwise a PG
		// full-table reconstruct of a table absent from the baseline would fall
		// through to the binlog-only (delta-only) report below, mislabeled as a
		// full-table reconstruct (#916). A PostgreSQL fold needs a snapshot to
		// start from (#1596).
		if query.SourceFlavor(db) == "postgres" {
			if cfg.OutputFormat != OutputFormatParquet && cfg.OutputFormat != OutputFormatPsql {
				return nil, ErrPGFullTableMydumper
			}
			return nil, fmt.Errorf("%s.%s has no snapshot at or before %s to rebuild it from; take one first (`bintrail-pg baseline`)",
				schema, table, cfg.At.UTC().Format(time.RFC3339))
		}
		// No baseline exists for this table. This can happen when: (1) the
		// table was empty at dump time and the baseline predates 0-row
		// Parquet support, or (2) the table was created after the last
		// baseline snapshot. Case (2) can hold real binlog-only rows (#766),
		// so fall back to a binlog-only reconstruction instead of silently
		// emitting an empty report — parity with the shim's _snapshot→
		// _flashback degrade (internal/shim/snapshot.go runSnapshotFullTable).
		// That degrade has no Parquet-mode counterpart. The fallback synthesizes a
		// placeholder CREATE TABLE from the observed row images
		// (binlogOnlySchemaPlaceholder) and reconstructs only the rows the window
		// happens to touch — neither is a baseline. Publishing it as one would
		// anchor every future reconstruct on a snapshot that silently omits every
		// row the window never touched, so refuse and name the only correct fix.
		if cfg.OutputFormat == OutputFormatParquet {
			return nil, fmt.Errorf(
				"%s.%s has no baseline snapshot at or before %s, so it cannot be re-emitted as one: "+
					"a snapshot derived only from binlog deltas would omit every row the window never touched — "+
					"take a real snapshot for this table first (`bintrail dump` + `bintrail baseline`)",
				schema, table, cfg.At.UTC().Format(time.RFC3339))
		}
		// Every other output is a dump an operator loads somewhere. Written
		// from the changes alone it looks like the table and is not, so it is
		// refused before anything is fetched or written unless the caller
		// asked for exactly that.
		if !cfg.AllowChangesOnly {
			return nil, &ChangesOnlyError{
				Schema: schema, Table: table, At: cfg.At,
				CreateRecordedAt: recordedCreateTableAt(ctx, db, schema, table, cfg.At),
			}
		}
		return reconstructBinlogOnly(ctx, cfg, schema, table, db, engine, resolver, dbName, rep, start)
	}
	rep.sourceAt = snapshotTime
	slog.Debug("baseline selected",
		"schema", schema, "table", table,
		"path", baselinePath, "snapshot_time", snapshotTime.UTC().Format(time.RFC3339))

	// ── 2. Read baseline Parquet metadata ──────────────────────────────────
	bmeta, err := baseline.ReadParquetMetadataAny(ctx, baselinePath)
	if err != nil {
		return nil, fmt.Errorf("read baseline metadata: %w", err)
	}
	// PostgreSQL baselines deliberately omit CreateTableSQL (pgbaseline embeds
	// an LSN anchor, not a mydumper CREATE TABLE), and every MySQL step below
	// reads it or a binlog coordinate, so a PostgreSQL table takes its own
	// path (#1596, reconstructPGTable). Detect PG via the LSN anchor first (no
	// DB read; written only by pgbaseline) then the recorded source flavor
	// (catches pre-#593 PG baselines with LSN==0, which reconstructPGTable
	// refuses with the remedy), BEFORE the MySQL-only CreateTableSQL check so a
	// genuine MySQL baseline missing that metadata still gets the "re-run
	// `bintrail baseline`" guidance.
	// Before either path: the read must be one the run's cut has reached, and
	// a PostgreSQL table takes none.
	if overridden {
		if err := checkOverrideReached(schema, table, bmeta, snapshotTime, query.SourceFlavor(db) == "postgres", cfg.cut); err != nil {
			return nil, err
		}
	}
	if bmeta.LSN != 0 || query.SourceFlavor(db) == "postgres" {
		switch {
		case cfg.OutputFormat != OutputFormatParquet && cfg.OutputFormat != OutputFormatPsql:
			return nil, ErrPGFullTableMydumper
		case cfg.pgRun == nil:
			// A PostgreSQL snapshot over an index that records no PostgreSQL
			// stream (ReconstructTables reads the run's end only for one): there
			// is no LSN order to fold it in.
			return nil, fmt.Errorf("%s.%s: the snapshot is a PostgreSQL one, but the index records no PostgreSQL source to fold its changes from", schema, table)
		}
		return reconstructPGTable(ctx, cfg, pgTableInput{
			schema: schema, table: table, db: db, engine: engine, resolver: resolver, dbName: dbName,
			baselinePath: baselinePath, snapshotTime: snapshotTime, bmeta: bmeta,
		}, rep, start)
	}
	if bmeta.CreateTableSQL == "" {
		return nil, fmt.Errorf(
			"baseline at %s lacks bintrail.create_table_sql metadata; "+
				"re-run `bintrail baseline` to embed the CREATE TABLE statement",
			baselinePath)
	}

	// ── 2a. A table capture leaves out: published as its full read left it ──
	if done, err := carryUncaptured(ctx, cfg, db, resolver, schema, table, baselinePath, snapshotTime, bmeta, rep, start); err != nil || done {
		return rep, err
	}

	// ── 2b. Table deltas (#1638): resume from the delta, not from the base ──
	// snapshotTime is already the chain's START when the base has a delta
	// beside it (FindBaseline), which is the bound every window-wide check
	// below wants. The event fetch is the one thing that resumes later: from
	// the delta's own anchor, because the delta already holds everything
	// before it. With deltas off the delta is never read, so the fetch starts
	// at the base's anchor and the run rewrites the table from the base alone.
	//
	// A rewrite staged outside the refresh (#3681) can take the place of the
	// base and its chain here (resumeTable, adoptStagedBase). The window-wide
	// refusals below keep the window the table had before that: the base's
	// time, anchor and DDL mark (refuseSince, refuseMeta), so a stage cannot
	// narrow what is refused, and the base's producer decides whether a
	// change of source server is asked about, so a stage cannot widen it
	// either. Everything else reads the adopted file.
	refuseSince, refuseMeta := snapshotTime, bmeta
	res, err := resumeTable(ctx, cfg, schema, table, overridden, baselinePath, snapshotTime, bmeta)
	if err != nil {
		return nil, err
	}
	if res.staged != "" {
		// A refusal or failure after the adoption names the stage, and the
		// stage goes: the next refresh runs as it would without it. A panic
		// too (guardAdoption).
		defer guardAdoption(ctx, &retErr, res, schema, table)
		if afterAdoptionHook != nil {
			afterAdoptionHook(schema, table)
		}
	}
	baselinePath, snapshotTime, bmeta = res.basePath, res.snapshotTime, res.bmeta
	prevDelta, fetchSince, anchorMeta := res.prev, res.fetchSince, res.anchorMeta
	// Where the window starts, not the base's time: the changes in the table's
	// deltas were folded by an earlier run, which may have kept no deletes.
	rep.sourceAt = fetchSince.Truncate(time.Second) // as snapshots are named

	// Whether this table's window is read by id instead of by binlog position
	// (#3497, idwindow.go). A read that fails reads by position, as before.
	// The read's own start, from its footer: snapshotTime is the folder's
	// time, which a table carried forward from the read does not share.
	readAt := bmeta.SnapshotTimestamp
	if readAt.IsZero() {
		readAt = snapshotTime
	}
	idw, byID, err := idWindowFloor(ctx, db, &cfg, anchorMeta, resumesFromFullRead(bmeta, anchorMeta), readAt)
	if err != nil {
		slog.Warn("could not tell whether the changes after the snapshot can be read in the order they were indexed; reading them by binlog position",
			"schema", schema, "table", table, "error", err)
		idw, byID, err = idWindow{}, false, nil
	}

	// ── 3. Resolve PK columns from the schema resolver ─────────────────────
	tm, err := resolver.Resolve(schema, table)
	if err != nil {
		return nil, fmt.Errorf("resolve schema for %s.%s: %w", schema, table, err)
	}
	pkCols := tm.PKColumnMetas()
	if len(pkCols) == 0 {
		return nil, fmt.Errorf("%s.%s has no primary key in the loaded snapshot; full-table reconstruct requires a PK", schema, table)
	}
	// Refuse to proceed when a PK column uses a type the canonicalizer
	// cannot handle. Emitting a warning isn't enough because operators
	// running with --log-level error won't see it and would silently get
	// wrong output — the same class of bug the full-table reconstruct
	// hardening exists to prevent. What is actually left out today is
	// FLOAT/DOUBLE, TIME, BIT, JSON and the spatial family; supportedPKType is the
	// authority, and this comment used to also name DECIMAL and the
	// BINARY/VARBINARY/BLOB family, which have been supported since #214 and
	// #1155 respectively.
	//
	// This loop deliberately does NOT skip an empty DataType, so a PG-shaped
	// snapshot that reached the MySQL path still gets PKTypeGateReason's
	// wrong-path verdict. Do not swap it for reconstruct.FirstUnsupportedPKType,
	// whose empty-skip is for callers with no upstream flavor check: it would
	// retire that verdict silently.
	for _, pkCol := range pkCols {
		if !supportedPKType(pkCol.DataType) {
			return nil, fullTablePKTypeRefusal(schema, table, pkCol)
		}
	}
	if err := checkCapturedSinceRead(schema, table, refuseMeta.CreateTableSQL); err != nil {
		return nil, err
	}
	// A generated column inside the PK can never canonicalize: the baseline
	// omits generated columns, so every probe row would die with
	// MissingPKColumnError deep in the merge. The one such shape this fold
	// reads is MariaDB system versioning (#2007), whose generated member is the
	// ROW END column MariaDB appends to the declared key: when the baseline's
	// own CREATE TABLE says so, the fold keys the table on the declared key and
	// reads each event for what it means to the current rows (sysVersioned).
	// Every other generated member keeps the up-front refusal (#1266).
	// Deliberately AFTER the type loop: an empty DataType must keep winning
	// the #1009 wrong-path verdict (PG-shaped snapshot on the MySQL path),
	// which only the type gate discriminates.
	sv, pkCols, err := sysVersioningFor(schema, table, bmeta.CreateTableSQL, pkCols)
	if err != nil {
		return nil, err
	}

	// For DATETIME/TIMESTAMP PK columns, warn loudly if the column_type
	// metadata is missing — the canonicalizer will fall back to a
	// Nanosecond()==0 heuristic that is correct for DATETIME(0) but
	// silently wrong for DATETIME(N>0) whole-second values. Operators
	// should re-run `bintrail snapshot` to refresh schema_snapshots with
	// the new column_type field (added in the precision-aware PK fix).
	for _, pkCol := range pkCols {
		dt := strings.ToLower(strings.TrimSpace(pkCol.DataType))
		if (dt == "datetime" || dt == "timestamp") && pkCol.ColumnType == "" {
			slog.Warn("full-table reconstruct: DATETIME/TIMESTAMP PK column has no column_type in schema_snapshots; "+
				"using best-effort precision heuristic — DATETIME(N>0) whole-second values may silently miss the baseline. "+
				"Re-run `bintrail snapshot` to refresh.",
				"schema", schema, "table", table, "column", pkCol.Name)
		}
	}

	// ── 3a-bis. Parquet mode only: refuse when the baseline's schema is no ──
	// longer the current one. The #602/#843 guards below catch drift only when
	// a delta event carries (or stops carrying) the column, so an ALTER that no
	// write followed is invisible to them — and the emitted snapshot would then
	// declare an obsolete CREATE TABLE over rows nobody can place. Only Parquet
	// mode: a mydumper dump is read by a human or myloader against a table they
	// chose, while a baseline is picked up automatically by every later
	// reconstruct.
	//
	// The window the DDL checks place statements in (3b, and the added
	// columns below): by position as well as by time (#1912). The anchor is
	// the BASE's, the start of everything this run replays whether or not it
	// resumes from a delta, and the cut is the run's (nil outside Parquet
	// mode). The mark comes from the same footer as the anchor it qualifies.
	// With a staged rewrite adopted (#3681), still the window before it: the
	// base's, not the staged file's (refuseMeta), so the refusals are exactly
	// the ones the table had without the stage.
	ddlWin := DDLWindow{Since: refuseSince, Until: cfg.At, Anchor: AnchorOf(refuseMeta), Cut: cfg.cut, Mark: ParseDDLMark(refuseMeta.DDLMark)}
	// createSQL is the CREATE TABLE this run publishes: the backup's, or the
	// backup's with the columns added inside the window (#3520), which added
	// then fills in.
	createSQL := bmeta.CreateTableSQL
	var added *addedColumnsPlan
	var dropped *droppedColumnsPlan
	var renamed *renamedColumnsPlan
	var widened *widenedColumnsPlan
	// recorded is the definition capture recorded that this run publishes in
	// place of the backup's (#3757); its Text is "" when it publishes the
	// backup's.
	var recorded recordedDef
	if cfg.OutputFormat == OutputFormatParquet {
		// Types only against a schema snapshot taken after this baseline and in
		// effect at the target (see checkBaselineSchemaCurrent).
		// Against when the CREATE TABLE was read, not the directory time: a
		// fold carries the statement unchanged, so a snapshot stamped at or
		// after the fold's own instant can still postdate the definition.
		// Same second counts (!Before): both are whole seconds.
		asOf := bmeta.CreateTableAsOf
		if asOf.IsZero() {
			asOf = snapshotTime
		}
		var typesTM *metadata.TableMeta
		typesFrom := 0
		if cfg.schemaAt != nil && !cfg.schemaAtTime.Before(asOf) {
			if t, rerr := cfg.schemaAt.Resolve(schema, table); rerr == nil {
				typesTM, typesFrom = t, cfg.schemaAt.SnapshotID()
			} else {
				slog.Warn("the schema snapshot in effect at the target does not describe this table; column types are not compared",
					"schema", schema, "table", table, "error", rerr)
			}
		}
		// Names against the latest snapshot, less the columns proven to have
		// been added after the target (#1675). Unproven, they stay and refuse.
		// From the table's own base, like the refusals (refuseMeta, #3681).
		namesTM, unplaced := foldNamesAtTarget(ctx, db, cfg, refuseMeta, tm, asOf, schema, table)
		if err := checkBaselineSchemaCurrent(createSQL, namesTM, typesTM, schema, table); err != nil {
			shapeIn := addedColumnsInput{
				DB: db, Schema: schema, Table: table, CreateSQL: createSQL, Names: namesTM,
				SystemVersioned: sv != nil, Window: ddlWin,
			}
			// Columns renamed inside the window are renamed in the copy
			// (#3749). Asked first: to the two plans below a renamed column
			// is one gone and one added, which neither takes.
			// Columns given a wider type inside the window are written from
			// the copy under the new type (#3749). Asked before the others:
			// it is the one plan for a table whose column names all stand.
			wid, wwhy := planWidenedColumns(ctx, shapeIn)
			if wid != nil {
				if perr := checkBaselineSchemaCurrent(wid.CreateTableSQL, namesTM, typesTM, schema, table); perr != nil {
					wid, wwhy = nil, "with the new definitions, the table still differs from the schema snapshot: "+perr.Error()
				}
			}
			if wid == nil && wwhy != "" {
				return nil, explainWindowStatements(ctx, db, explainWidenedColumns(explainUnplacedColumns(err, unplaced), wwhy), schema, table, ddlWin)
			}
			var ren *renamedColumnsPlan
			rwhy := ""
			if wid == nil {
				ren, rwhy = planRenamedColumns(ctx, shapeIn)
			}
			if ren != nil {
				if perr := checkBaselineSchemaCurrent(ren.CreateTableSQL, namesTM, typesTM, schema, table); perr != nil {
					ren, rwhy = nil, "with the new names, the table still differs from the schema snapshot: "+perr.Error()
				}
			}
			if ren == nil && rwhy != "" {
				return nil, explainWindowStatements(ctx, db, explainRenamedColumns(explainUnplacedColumns(err, unplaced), rwhy), schema, table, ddlWin)
			}
			// Columns added inside the window are filled in, not read from
			// the source again, when the index proves what they hold (#3520).
			// The new CREATE TABLE must then pass the same check; if it does
			// not, the refusal is the one above, with the reason.
			var plan *addedColumnsPlan
			why := ""
			if ren == nil && wid == nil {
				plan, why = planAddedColumns(ctx, shapeIn)
			}
			if plan != nil {
				if perr := checkBaselineSchemaCurrent(plan.CreateTableSQL, namesTM, typesTM, schema, table); perr != nil {
					plan, why = nil, "with them added, the table still differs from the schema snapshot: "+perr.Error()
				}
			}
			// Columns dropped inside the window leave the copy the same way
			// (#3749), when nothing was added as well.
			if wid != nil {
				createSQL, widened = wid.CreateTableSQL, wid
			} else if ren != nil {
				createSQL, renamed = ren.CreateTableSQL, ren
			} else if plan == nil && why == "" {
				drop, dwhy := planDroppedColumns(ctx, shapeIn)
				if drop != nil {
					if perr := checkBaselineSchemaCurrent(drop.CreateTableSQL, namesTM, typesTM, schema, table); perr != nil {
						drop, dwhy = nil, "without them, the table still differs from the schema snapshot: "+perr.Error()
					}
				}
				if drop == nil {
					return nil, explainWindowStatements(ctx, db, explainDroppedColumns(explainUnplacedColumns(err, unplaced), dwhy), schema, table, ddlWin)
				}
				createSQL, dropped = drop.CreateTableSQL, drop
			} else if plan == nil {
				return nil, explainWindowStatements(ctx, db, explainAddedColumns(explainUnplacedColumns(err, unplaced), why), schema, table, ddlWin)
			} else {
				createSQL, added = plan.CreateTableSQL, plan
			}
		}
		// The definition capture recorded after the table's newest schema
		// change in the window (#3757), when its columns are the ones above.
		// A system-versioned table (MariaDB) keeps its own: its definition
		// carries the period columns, which the check above leaves out.
		// Why no recorded definition is used, for the refusal below.
		noRecorded := "there is none"
		if sv == nil {
			def, why, err := recordedDefinition(ctx, db, schema, table, createSQL, ddlWin, definitionFloor(bmeta), baseline.SourceReadOf(bmeta).At)
			switch {
			case err != nil:
				noRecorded = "it could not be read: " + err.Error()
				slog.Warn("could not check for a definition capture recorded after a schema change; the snapshot keeps the one it has",
					"schema", schema, "table", table, "error", err)
			case def.Text != "":
				createSQL, recorded = def.Text, def
				if added != nil {
					added.CreateTableSQL = def.Text
				}
				if dropped != nil {
					dropped.CreateTableSQL = def.Text
				}
				if renamed != nil {
					renamed.CreateTableSQL = def.Text
				}
				if widened != nil {
					widened.CreateTableSQL = def.Text
				}
			case def.Same:
				// The recorded definition is the backup's less the column
				// lines: the server changed no other line.
				noRecorded = ""
			case why != "":
				noRecorded = why
				// A reason that stays would be said at every update until
				// the table's next schema change or full read: at Info by
				// the update whose window holds the statement, then Debug.
				level := slog.LevelDebug
				if def.Passing || def.Fresh {
					level = slog.LevelInfo
				}
				slog.Log(ctx, level, "the definition capture recorded after a schema change is not used; the snapshot keeps the one it has",
					"schema", schema, "table", table, "reason", why)
			}
		}
		// A dropped column that a key or a constraint named: the backup's
		// statement less its line is not the table's definition, and only
		// the one capture recorded is (#3749).
		if dropped != nil && dropped.NeedsRecorded != "" && recorded.Text == "" && noRecorded != "" {
			return nil, explainWindowStatements(ctx, db, fmt.Errorf("%w: %s.%s: column(s) %s were dropped since the backup, %s, and capture recorded no definition of the table after the ALTER TABLE that this update can use: %s",
				ErrSchemaChanged, schema, table, dropped.names(), dropped.NeedsRecorded, noRecorded), schema, table, ddlWin)
		}
		// The same for a renamed column: MySQL renamed it in that line too.
		if renamed != nil && renamed.NeedsRecorded != "" && recorded.Text == "" && noRecorded != "" {
			return nil, explainWindowStatements(ctx, db, fmt.Errorf("%w: %s.%s: column(s) %s were renamed since the backup, %s, and capture recorded no definition of the table after the ALTER TABLE that this update can use: %s",
				ErrSchemaChanged, schema, table, renamed.names(), renamed.NeedsRecorded, noRecorded), schema, table, ddlWin)
		}
		// A DDL on this table that ran between the CREATE TABLE and the target
		// but was recorded after the target (capture behind, #1667) is not in
		// effect by snapshot time, so types are also compared with the newest
		// snapshot taken for such a DDL, when it is newer than the one compared
		// above (or none was). It read the schema after the DDL, maybe after
		// later ones too, so it is an extra comparison and never replaces the
		// one above: a difference can refuse a restore that would have been
		// right, never publish one that is wrong. Decoding keeps snapshot
		// times: dating a snapshot at its DDL would decode the rows between
		// that DDL and a later one it already holds with the wrong definition.
		ddlSnap, err := snapshotForDDLInWindow(ctx, db, schema, table, asOf, cfg.At)
		if err != nil {
			return nil, err
		}
		if ddlSnap > typesFrom {
			if t, rerr := resolveSnapshotTable(db, resolver, ddlSnap, schema, table); rerr != nil {
				slog.Warn("the schema snapshot taken for a DDL before the target does not describe this table; column types are not compared with it",
					"schema", schema, "table", table, "snapshot_id", ddlSnap, "error", rerr)
			} else if err := checkBaselineSchemaCurrent(createSQL, namesTM, t, schema, table); err != nil {
				return nil, explainUnplacedColumns(err, unplaced)
			}
		}
		if dropped != nil {
			slog.Info("columns dropped since the backup are taken out of the copy from the recorded ALTER TABLE; "+
				"the table is written again from the copy, not read from the source",
				"schema", schema, "table", table, "columns", dropped.names())
		}
		if renamed != nil {
			slog.Info("columns renamed since the backup are renamed in the copy from the recorded ALTER TABLE; "+
				"the table is written again from the copy, not read from the source",
				"schema", schema, "table", table, "columns", renamed.names())
		}
		if widened != nil {
			slog.Info("columns given a wider type since the backup are written under it from the recorded ALTER TABLE; "+
				"the table is written again from the copy, not read from the source",
				"schema", schema, "table", table, "columns", widened.names())
		}
		if added != nil {
			slog.Info("columns added since the backup are filled in from the recorded ALTER TABLE; "+
				"the table is written again from the copy, not read from the source",
				"schema", schema, "table", table, "columns", added.names())
		}
		// A gapped ancestor taints every descendant: the events it lost are
		// still lost. Warn on READ as well as stamping on write, so an operator
		// reconstructing from such a chain is told once per run rather than
		// having to inspect a Parquet footer.
		if bmeta.CaptureGap != "" {
			slog.Warn("the baseline this reconstruction is anchored on was itself published over a KNOWN capture gap; "+
				"its missing events are missing here too",
				"schema", schema, "table", table, "baseline", baselinePath, "capture_gap", bmeta.CaptureGap)
		}
		// Same for a read taken with no locks (#1380). Only the known case:
		// a snapshot with no record is every snapshot written before the
		// record existed, and a line per table per run for those says nothing.
		if baseline.ReadConsistencyOf(bmeta) == baseline.ReadTorn {
			slog.Warn("the snapshot this is built on was taken with no locks, so its rows may not agree with each other; "+
				"what is built from it inherits that",
				"schema", schema, "table", table, "baseline", baselinePath, "lock_mode", bmeta.LockMode)
		}
	}

	// ── 3b. Refuse if a TRUNCATE/DROP/RENAME hit this table in the window ──
	// TRUNCATE/DROP emit no row events (#764): without this check the merge
	// below would replay the baseline straight through and silently
	// resurrect rows the DDL actually deleted. ddlWin is defined at 3a-bis.
	if err := CheckDestructiveDDL(ctx, db, schema, table, ddlWin); err != nil {
		return nil, err
	}
	afterDestructiveDDLCheck()
	// A row change capture dropped for its number of columns is in no window
	// (#3851): the table would be published without it, as up to date. Only
	// where the result is the next update's base, as for 3a-bis.
	if cfg.OutputFormat == OutputFormatParquet {
		if err := checkCaptureDropped(ctx, db, schema, table, ddlWin.Anchor, ddlWin.Since); err != nil {
			return nil, err
		}
	}
	// ── 3b-bis. A copy an earlier update wrote stored values into (#3836) ──
	// Said, or refused for a table the operator named. A table found clean
	// is asked once: a file written after it says so.
	valuesChecked := false
	if cfg.OutputFormat == OutputFormatParquet {
		var tip *baseline.DumpMetadata
		if prevDelta != nil {
			tip = &prevDelta.Meta
		}
		valuesChecked, rep.StoredValues, err = addedValuesChecked(ctx, db, schema, table, bmeta, tip, AnchorOf(anchorMeta),
			slices.Contains(cfg.RereadStoredValues, schema+"."+table))
		if err != nil {
			return nil, err
		}
		if rep.StoredValues != "" {
			slog.Warn("snapshot update: "+rep.StoredValues, "schema", schema, "table", table)
		}
	}
	// An ALTER that narrowed a column's character set (#2735) changed values
	// with no row events only where a value held a character the new set
	// cannot: the merge checks each value it carries from before it
	// (mergeCore.Narrowings), and what cannot be checked is said here.
	narrowings, err := FindCharsetNarrowings(ctx, db, schema, table, ddlWin)
	if err != nil {
		return nil, err
	}
	for _, note := range narrowings.Notes() {
		slog.Warn("reconstruct: "+note, "schema", schema, "table", table)
	}
	stampMark := markToStamp(cfg.ddlMark, ddlWin)

	// ── 3b'. Refuse when the source's binlog numbering started over (#2160) ──
	// Before the capture-gap check, and outside --allow-gaps: the window is
	// read by position from the anchor, and positions from before and after
	// a new numbering cannot be compared, so no flag can make it readable. A
	// proven renumbering names its own remedy (a new full snapshot) rather
	// than the gap message's flag. See renumbered.go.
	// An explicit --at bounds both checks by the read: this table, from
	// fetchSince to At (#2182). A refresh keeps the whole-index check, and so
	// does a Parquet snapshot: its window also ends at the cut, the position
	// of the first change past At, and after a restart past At that position
	// is in the new numbering, where it sorts before changes the read needs.
	boundedAt := cfg.ExplicitAt && cfg.OutputFormat != OutputFormatParquet
	// A check that could not tell (#2186) is said out loud under an explicit
	// --at, where a person reads the run's output; a refresh keeps its log
	// line (the check's own notice) and its capturedBackBelow guard below.
	var unchecked string
	numberingCheck := numberingCheckFor(ctx, db, AnchorOf(anchorMeta), anchorMeta.EventMark, cfg.ExplicitAt, &unchecked)
	if byID || (idw.postpone && carriesAsRead(baselinePath)) {
		// A window read by id does not compare positions, so a numbering that
		// started over (or two servers numbered apart, #3497) hides nothing; nor
		// does a window this update does not read (3d).
		numberingCheck = func(ReadWindow) error { return nil }
	}
	if boundedAt {
		// Bounded only while the live binlog_events holds all the read
		// reaches, before and after the check (checkNumberingForRead).
		boundedAt, err = checkNumberingForRead(ctx, db, dbName,
			query.Options{Schema: schema, Table: table, Since: &fetchSince, SincePos: AnchorOf(anchorMeta)}, cfg.At, numberingCheck)
	} else {
		err = numberingCheck(ReadWindow{})
	}
	if err != nil {
		return nil, err
	}
	if cfg.ExplicitAt && unchecked != "" {
		slog.Warn(fmt.Sprintf("reconstruct %s.%s at %s: %s", schema, table, cfg.At.UTC().Format(time.RFC3339), unchecked))
	}
	// For a snapshot whose mark names no server (written before marks did),
	// and only for a position a refresh cut from the index: capture records the
	// new server when it reconnects, before it indexes anything from it, so a
	// cut taken before that record is in the old server's numbering and one
	// taken after it is in the new one's, and its time says which. A dump's
	// position was read from whatever server answered when the dump ran,
	// which that record's time cannot tell (capture may notice the new
	// server only after the dump), so it is not compared.
	// Under an explicit --at, a mark that names the server (the check above
	// already asked whether capture left it by At) bounds this one by At too:
	// only a server change recorded up to At, such as a failover and a
	// failback that both came before it, can touch the read. A mark that
	// names no server says nothing about which server the position belongs
	// to, so it keeps the whole-index form, as verify and _snapshot keep the
	// no-mark behavior (#2174).
	// The record's time is when capture noticed the new server (at stream
	// start, not when the binlog connection reconnects on its own to the same
	// address), which can be long after the switch: changes the new server made before At and before that
	// record are still read, and the position checks above see them when the
	// new server's files sort below the mark; when they sort above it, the
	// read by position includes them.
	// A window read by id compares no positions, so a capture that moved to
	// another node of the same Galera cluster (a restart behind a proxy) is
	// no reason to refuse it (#3586); a change to any other server still is.
	// Asked of the table's own base (refuseMeta), not of a staged rewrite it
	// adopted (#3681): B' is stamped as a refresh's file whatever its base
	// was, and over a dump's chain this check would then run where the
	// refresh without the stage never runs it.
	if refuseMeta.Producer == baseline.ProducerReconstruct {
		until := time.Time{}
		if m := ParseEventMark(anchorMeta.EventMark); boundedAt && m != nil && m.ServerUUID != "" {
			until = cfg.At
		}
		if err := checkSourceReplaced(ctx, db, fetchSince, until, byID); err != nil {
			return nil, err
		}
	}

	// ── 3c. Refuse/warn on a stamped capture gap inside the window (#765) ──
	// stream_state.gap_lost_at records an irreparable capture gap (source
	// binlogs purged before the stream caught up); unlike the archive-coverage
	// gap the fetch below guards against — and that step 5 runs on its own when
	// it skips that fetch — no amount of archive resolution can fill this, so it
	// must be checked directly.
	// The finding is kept, not just acted on: under --allow-gaps the run
	// proceeds over a known permanent loss, and a Parquet snapshot published
	// that way must carry the fact in its own metadata (#1170). A log line
	// cannot: the artifact outlives the terminal.
	// From the base's time even when a staged rewrite was adopted (#3681):
	// the same window as the DDL checks above.
	capGap, err := CheckCaptureGapStatus(ctx, db, schema, table, refuseSince, cfg.At, cfg.AllowGaps)
	if err != nil {
		return nil, err
	}
	// An accepted loss that left capture BELOW the anchor (#2160): what a
	// position-mode stream does after a RESET MASTER. The flag accepts lost
	// events, not a window that can no longer be read by position.
	if anchorMeta.BinlogFile != "" && anchorMeta.BinlogPos > 0 {
		anchor := query.BinlogPos{File: anchorMeta.BinlogFile, Pos: uint64(anchorMeta.BinlogPos)}
		if err := capturedBackBelow(capGap, &anchor, cfg.cut); err != nil {
			return nil, err
		}
	}

	// ── 3d. The first update after a full read, capture behind the read ────
	// After every refusal above (a TRUNCATE in the window still refuses), and
	// before the fetch and the archive record: see postponeAfterFullRead.
	if idw.postpone && added != nil {
		// Carried forward as the read left it, the table would keep the old
		// CREATE TABLE. The plan proved its ADDs after the read's anchor and
		// at or before a cut capture has not passed the read by, so this
		// cannot happen; if it does, refuse as before (#3520).
		return nil, fmt.Errorf("%w: %s.%s: column(s) %s were added since the backup, and capture has not passed the full read yet",
			ErrSchemaChanged, schema, table, added.names())
	}
	if idw.postpone && dropped != nil {
		// The same, for columns dropped (#3749).
		return nil, fmt.Errorf("%w: %s.%s: column(s) %s were dropped since the backup, and capture has not passed the full read yet",
			ErrSchemaChanged, schema, table, dropped.names())
	}
	if idw.postpone && widened != nil {
		// The same, for columns given a wider type (#3749).
		return nil, fmt.Errorf("%w: %s.%s: the type of column(s) %s changed since the backup, and capture has not passed the full read yet",
			ErrSchemaChanged, schema, table, widened.names())
	}
	if idw.postpone && renamed != nil {
		// The same, for columns renamed (#3749).
		return nil, fmt.Errorf("%w: %s.%s: column(s) %s were renamed since the backup, and capture has not passed the full read yet",
			ErrSchemaChanged, schema, table, renamed.names())
	}
	// The kept rows of this table's window (#3935), staged until the run's
	// snapshot is complete. A run that fails removes its staging folder.
	var kept *keptSink
	if cfg.KeepDeletedRows && cfg.OutputFormat == OutputFormatParquet && cfg.snapshotDir != "" {
		kept = newKeptSink(baseline.KeptStagingDir(cfg.OutputDir, filepath.Base(cfg.snapshotDir)), schema, table, createSQL, pkCols)
		kept.renamed, kept.added = renamed, added
	}
	if idw.postpone {
		done, err := postponeAfterFullRead(ctx, cfg, schema, table, baselinePath, readAt, rep)
		if err != nil {
			return nil, err
		}
		if done {
			rep.keptPending = true
			rep.Duration = time.Since(start)
			return rep, nil
		}
	}

	// ── 4. Fetch events via the shared helper (gap-aware) ──────────────────
	fetchOpts := query.Options{
		Schema: schema,
		Table:  table,
		Since:  &fetchSince,
		Until:  &cfg.At,
		// No PKValues filter — we want every event for this table.
	}
	// Anchor the delta window's lower bound on the baseline's exact recorded
	// binlog position instead of its imprecise dump-start DATETIME (#797): a
	// transaction whose statement executed just before snapshotTime but
	// committed just after it would otherwise fall through both the dump's
	// MVCC snapshot AND a Since-only fetch, silently missing from the
	// reconstruction. Older baselines that never recorded a position
	// (BinlogFile=="" or BinlogPos==0, the established "absent" convention —
	// see baseline.DumpMetadata) fall back to the plain Since-only fetch.
	if anchorMeta.BinlogFile != "" && anchorMeta.BinlogPos > 0 {
		fetchOpts.SincePos = &query.BinlogPos{File: anchorMeta.BinlogFile, Pos: uint64(anchorMeta.BinlogPos)}
	}
	// Whether a stream wrote this index decides both halves of the event-id
	// floor (#1720): whether the anchor's stamp may floor THIS fetch, and
	// whether this fold may leave a stamp for the next one. See eventIDFloor.
	// CheckCaptureGapStatus above already read stream_state on this path, so
	// an error here is the same failure it would have raised, named.
	captured, serr := query.StreamCaptured(ctx, db)
	if serr != nil {
		return nil, fmt.Errorf("%s.%s: read stream_state for the event-id floor: %w", schema, table, serr)
	}
	// The stamp is an id, and an index dropped and created again starts its
	// ids over (#3527): checked before it floors anything. See
	// dropStaleEventIDFloor for why the anchor itself loses it.
	if anchorMeta, err = dropStaleEventIDFloor(ctx, db, schema, table, anchorMeta, captured); err != nil {
		return nil, err
	}
	fetchOpts.SinceEventID = eventIDFloor(anchorMeta, captured)
	if byID {
		// The window by id (#3497): after the anchor's id, up to the run's.
		// SincePos and UntilPos stay for the time floor; they are not compared.
		fetchOpts.ByEventID, fetchOpts.SinceEventID, fetchOpts.UntilEventID = true, idw.after, cfg.cutEventID
	}
	// In Parquet mode the window's upper bound is the run's binlog cut, not just
	// the target time. This is what makes the emitted snapshot a valid anchor:
	// the set folded here (end_pos <= cut) and the set the NEXT reconstruct
	// fetches from this snapshot (start_pos >= cut) partition the binlog exactly.
	// The `Until: cfg.At` filter above stays and is a strict superset of the
	// positional window by construction — see ResolveSnapshotCut for the proof
	// and for why the reverse derivation (a position from a time cut) is not
	// safe. cfg.cut is nil only when the index holds no events at all, where the
	// window is empty either way.
	if cfg.OutputFormat == OutputFormatParquet && cfg.cut != nil {
		fetchOpts.UntilPos = cfg.cut
	}
	if fetchOpts.SincePos != nil {
		inherited := cfg.archiveCuts.forBaseline(baselinePath, schema, table)
		fetchOpts.ArchivesCheckedThrough = inherited
		inheritedID := cfg.archiveCuts.forBaselineID(baselinePath, schema, table)
		if byID {
			fetchOpts.ArchivesCheckedThroughID = inheritedID
		}
		// What this run's directory will say for the table: this run's cut
		// when it checked the archives itself, otherwise the folder's value
		// it was read with. Written only if the whole run completes.
		cfg.archiveCuts.record(schema, table, cfg.archivesChecked, cfg.cut, inherited, cutEventIDToStamp(&cfg), inheritedID)
	}
	// nil ArchiveFetcher → the container-safe parquetquery.Fetch. Resolved here
	// at the point of use so both ReconstructTables and any direct
	// ReconstructTable caller get the default (#510).
	fetcher := cfg.ArchiveFetcher
	if fetcher == nil {
		fetcher = parquetquery.Fetch
	}
	// ── 5. Stream the window and fold it into the change map ──────────────
	// Paged, not materialized (#1097): the window is walked in ascending
	// (event_timestamp, event_id) order and folded page by page, so the raw
	// event slice never exists in full. foldEventWindow also runs the per-event
	// ENUM/base64 decoding (#475/#476/#668) and the #592/#782 guards on each
	// page before trimming it into the map — see its doc comment for why those
	// guards MUST live there and not on the finished map.
	//
	// Skipped entirely when the positional window cannot hold an event (#1689).
	// The fetch is bounded below by the baseline's anchor and above by the run's
	// cut, so a cut that has not passed the anchor leaves no room between them
	// and the query can only come back empty — after walking the index to find
	// that out, which on a real index was the bulk of a refresh that applied
	// nothing. Placed HERE, after steps 3a-bis/3b/3c: every refusal that does
	// not depend on events still runs, so a TRUNCATE or a schema change is
	// caught on a table this skips. The per-event refusals that live INSIDE the
	// fold (#592, #782, the touched-row budget) do not run, and cannot fire on
	// a window with no events.
	//
	// The refusal that does not survive on its own is the archive-coverage
	// check, because the fetch is where it lives, so the skip runs it. That is
	// not belt-and-braces. The proof says the query returns nothing, which is
	// true whatever coverage says — but reading that as "nothing changed" is
	// only sound over a window that could be READ. An hour nobody can read may
	// have held events above the anchor, events that would also have carried
	// the cut past it. This path runs unattended, where AllowGaps is false
	// precisely because nobody is watching it publish.
	fc := withFoldBudgets(cfg, foldConfig{
		DB:             db,
		Engine:         engine,
		DBName:         dbName,
		Resolver:       resolver,
		Schema:         schema,
		Table:          table,
		PKCols:         pkCols,
		SysVersioned:   sv,
		Opts:           fetchOpts,
		AllowGaps:      cfg.AllowGaps,
		ArchiveFetcher: fetcher,
		// This path merges over a baseline, the one merge that reads a spill.
		SpillOverBudget: true,
		Heads:           cfg.heads,
	})
	if kept != nil {
		if !cfg.keptSoFar.Through.IsZero() && rep.sourceAt.After(cfg.keptSoFar.Through) {
			lost, gerr := kept.addBefore(ctx, fc, cfg.keptSoFar, rep.sourceAt)
			if gerr != nil {
				kept.discard()
				return nil, gerr
			}
			rep.keptLost = lost
		}
		fc.Deleted = kept.add
	}
	fold := &foldResult{Changes: map[string]*query.ResultRow{}}
	if windowEmpty(fetchOpts) {
		if cerr := verifyFoldCoverage(ctx, fc); cerr != nil {
			// Wrapped exactly as the fetch wraps it, so the remediation an
			// operator reads does not depend on which path ran.
			return nil, annotateFoldFetchError(cerr, fc)
		}
		// Info, not Debug: this is the operator's fact, at the same level as
		// the per-table line the run ends with either way ("table carried
		// forward unchanged" under CarryForwardUnchanged, "table reconstructed"
		// otherwise).
		//
		// The message states the two coordinates and stops there. The cut is
		// resolved ONCE PER RUN over the whole index while the anchor is per
		// table, so "capture is behind" is the usual cause but not one this
		// comparison establishes — same reason query.GapRange exists.
		slog.Info("skipping the event fetch: the run's cut is at or before this baseline's anchor, "+
			"so the window cannot hold an event",
			"schema", schema, "table", table,
			"anchor", fetchOpts.SincePos.File+":"+strconv.FormatUint(fetchOpts.SincePos.Pos, 10),
			"cut", fetchOpts.UntilPos.File+":"+strconv.FormatUint(fetchOpts.UntilPos.Pos, 10))
	} else {
		var ferr error
		fold, ferr = foldWindow(ctx, fc)
		if ferr != nil {
			if kept != nil {
				kept.discard()
			}
			return nil, ferr
		}
	}
	if kept != nil {
		if kerr := kept.close(); kerr != nil {
			fold.close()
			return nil, kerr
		}
		rep.KeptRows = kept.rows
	}
	// Deletes the changes a spilled fold wrote to disk, on every return below.
	defer fold.close()
	rep.EventsApplied = fold.Total
	rep.FetchDuration, rep.FoldDuration = fold.FetchDuration, fold.FoldDuration
	changes := fold.Changes

	// Warn on a gap between the baseline anchor and the first indexed event.
	// The single-row path already does this (cli/reconstruct.go); the full-table
	// path previously emitted a dump silently missing that gap with no signal
	// (#781). Same call/semantics as single-row: warn-only, --allow-gaps governs
	// the coverage-gap fetch above and CheckCaptureGap, not this
	// baseline-vs-first-event visibility warning. bmeta was read in step 2; the
	// first event is carried out of the fold because its page is gone by now.
	// Where capture started proves coverage for a MySQL or MariaDB source on a
	// fresh install, where the oldest event cannot (#3613); PostgreSQL has its
	// own in CoverageStart.
	if fold.First != nil {
		flavor := query.SourceFlavor(db)
		start, startOK := query.CoverageStart(db, flavor)
		var hist CaptureHistory
		if flavor != "postgres" {
			hist = ReadCaptureHistory(ctx, db, dbName)
		}
		WarnBaselineFirstEventGap(flavor, anchorMeta, *fold.First, start, startOK, hist, schema, table)
	}

	// Said here, past every step that publishes the table as it was.
	if recorded.Text != "" {
		slog.Info("the table's definition changed since the backup file was written; the update writes the table again with the one capture recorded",
			"schema", schema, "table", table, "recorded", recorded.At)
	}

	// ── 5a. Table deltas (#1638) take over publication entirely ────────────
	// Behind every refusal above, for the reason 5b states for itself.
	if cfg.TableDeltas && cfg.OutputFormat == OutputFormatParquet {
		// A table delta keeps the base's rows without reading them, so a
		// value a narrowing ALTER replaced with '?' cannot be checked there
		// (#2735), and a published snapshot is the next run's start.
		if narrowings.Checked() {
			return nil, fmt.Errorf("%w: %s.%s: %s. A table delta does not read those rows, so it cannot tell; "+
				"take a full snapshot of the table, which will hold it as it is after the alter table",
				ErrSchemaChanged, schema, table, narrowings.UntouchedNote())
		}
		err := publishWithTableDelta(ctx, tableDeltaPublish{
			cfg: cfg, schema: schema, table: table,
			basePath: baselinePath, chainStart: snapshotTime, baseMeta: bmeta, anchorMeta: anchorMeta,
			prev: prevDelta, fold: fold, capGap: capGap, pkCols: pkCols,
			currentGenerated: generatedByName(tm.Columns), streamCaptured: captured,
			repeats:       idw.repeats,
			ddlMark:       stampMark,
			added:         added,
			dropped:       dropped,
			renamed:       renamed,
			widened:       widened,
			recorded:      recorded,
			stagedAdopted: res.staged,
			valuesChecked: valuesChecked,
		}, rep)
		if err != nil {
			return nil, err
		}
		rep.Duration = time.Since(start)
		return rep, nil
	}

	// ── 5b. Nothing changed: publish the previous file instead of rewriting ─
	// Placed HERE on purpose: after the fold, so the change map is known, and
	// after steps 3a-bis/3b/3c, so every refusal still runs first. A TRUNCATE
	// emits no row events, so an empty change map alone would not mean the
	// table is untouched — CheckDestructiveDDL is what makes it mean that.
	//
	// This also skips step 6, which reads the whole baseline back for DuckDB,
	// so the saving is the read as well as the write.
	//
	// capGap is passed in because step 3c does NOT refuse under --allow-gaps:
	// it returns the finding and lets the run proceed. See carryForwardEligible
	// for why a known gap disqualifies a table from being carried at all.
	// Not across a narrowing ALTER (#2735): carrying the file forward keeps
	// every row without reading it, and the merge below checks each one.
	// Nor with columns added in the window (#3520): the file carried would
	// keep the old CREATE TABLE and lack them.
	// Nor with a definition capture recorded (#3757), for the same reason.
	if added == nil && dropped == nil && renamed == nil && widened == nil && recorded.Text == "" && !narrowings.Checked() && carryForwardEligible(cfg.CarryForwardUnchanged, cfg.OutputFormat, baselinePath, fold.changeCount(), capGap) {
		linked, cerr := carryForward(ctx, baselinePath, cfg.snapshotDir, schema, table)
		if cerr != nil {
			return nil, fmt.Errorf("carry %s.%s forward unchanged: %w", schema, table, cerr)
		}
		rep.CarriedForward = true
		rep.CarriedByLink = linked
		// Relative to the snapshot dir, matching what mergeBaselineIntoParquet
		// sets for a table it writes: one field cannot mean two things, and
		// consumers join it themselves (internal/cli/drill.go does).
		rep.Files = []string{filepath.Join(schema, table+".parquet")}
		rep.Duration = time.Since(start)
		// CarriedForward stays "published by reuse rather than by folding",
		// true for the copy arm too; the link-versus-copy split rides
		// CarriedByLink (#1578) so the console's disk claim can count only
		// the arm that saved disk. carryForward logs the cause of a copy.
		slog.Info("table carried forward unchanged", "schema", schema, "table", table,
			"reason", "no events in the window", "linked", linked,
			"fetch_ms", rep.FetchDuration.Milliseconds(), "fold_ms", rep.FoldDuration.Milliseconds())
		return rep, nil
	}

	// ── 6. Materialize the baseline locally for DuckDB streaming ───────────
	localPath, cleanup, err := materializeBaselineLocalIn(ctx, baselinePath, cfg.DuckDBTuning, cfg.DownloadDir, cfg.SpaceCheck)
	if err != nil {
		return nil, fmt.Errorf("materialize baseline: %w", err)
	}
	defer cleanup()

	// ── 7-9. Merge baseline + changes into the output writer ──────────────
	// The merge loop is extracted so it can be unit-tested without MySQL.
	in := mergeInput{
		LocalBaselinePath: localPath,
		CreateTableSQL:    createSQL,
		Added:             added,
		Dropped:           dropped,
		Renamed:           renamed,
		DefinitionFrom:    recorded.From,
		Schema:            schema,
		Table:             table,
		PKCols:            pkCols,
		Columns:           tm.Columns,
		Changes:           changes,
		Spill:             fold.Spill,
		LastEventID:       lastEventIDFor(fold, anchorMeta, captured),
		ImageColumns:      fold.ImageColumns,
		SawImage:          fold.SawImage,
		CurrentGenerated:  generatedByName(tm.Columns),
		Narrowings:        narrowings,
		OutputDir:         cfg.OutputDir,
		ChunkSize:         cfg.ChunkSize,
		SpaceCheck:        cfg.SpaceCheck,
		DuckDBTuning:      cfg.DuckDBTuning,
	}
	if cfg.OutputFormat == OutputFormatParquet {
		in.SnapshotDir = cfg.snapshotDir
		in.SnapshotAt = cfg.At
		in.Cut = cfg.cut
		in.CutEventID = cutEventIDToStamp(&cfg)
		in.GapsAllowed = cfg.AllowGaps
		in.DDLMark = stampMark
		in.EventMark = cfg.eventMark
		in.CaptureGap = capGap
		in.SourceBaseline = baselineMeta{
			Path:     baselinePath,
			Time:     snapshotTime,
			Metadata: bmeta,
		}
		// With deltas off the fold resumes from the base's own anchor, a chain
		// beside it or not, so the base alone is what it folds.
		in.FoldedFrom = baseline.SourceReadOf(bmeta)
		in.AddedValuesChecked = valuesChecked
		if err := mergeBaselineIntoParquet(ctx, in, rep); err != nil {
			return nil, err
		}
	} else if err := mergeBaselineIntoWriter(ctx, in, rep); err != nil {
		return nil, err
	}
	rep.Duration = time.Since(start)

	slog.Info("table reconstructed",
		"schema", schema, "table", table,
		"baseline_rows", rep.BaselineRows,
		"events_applied", rep.EventsApplied,
		"updates_applied", rep.UpdatesApplied,
		"inserts_emitted", rep.InsertsEmitted,
		"deletes_skipped", rep.DeletesSkipped,
		"fetch_ms", rep.FetchDuration.Milliseconds(),
		"fold_ms", rep.FoldDuration.Milliseconds(),
		"duration_ms", rep.Duration.Milliseconds())
	return rep, nil
}

// eventIDFloor is the event_id floor a fetch may take from its anchor
// (#1720): the anchor's recorded last event id, and only when a stream wrote
// the index. The floor is a hint under the premise that ascending event_id is
// binlog order — the premise ResolveSnapshotCut already makes — and the exact
// gate stays the position (SincePos). `bintrail index --files` assigns ids in
// the order the files were given, so there the floor could sit above a
// later-position event and skip it for good.
//
// The same premise gates the STAMP (lastEventIDFor), not only its use: a
// stamp made while files were being indexed out of order, then trusted once
// a stream starts on that same index, would floor the fetch on a file-era id
// with no error anywhere. A fold leaves a stamp only on an index a stream
// wrote, so no file-era id ever reaches a stream-era floor. What the gate
// does NOT cover is `--files` handed out of order while the stream exists:
// that index is already outside what a refresh chain supports, for the cut
// before the floor (see ResolveSnapshotCut's assumptions). Files indexed
// after the stream started, in order, are harmless: their ids are higher,
// so the floor admits them, and the position gate decides as before.
func eventIDFloor(anchor baseline.DumpMetadata, streamCaptured bool) uint64 {
	if !streamCaptured {
		return 0
	}
	return anchor.LastEventID
}

// dropStaleEventIDFloor returns anchor without its stamp (LastEventID 0) when
// the index no longer vouches for it (eventIDFloorHolds), and anchor as it is
// otherwise. No floor to take (no stamp, or no stream wrote the index): no
// query. The stamp goes from the anchor, not only from the fetch: kept there,
// lastEventIDFor would carry it into the files this fold writes, beside a
// fresh event mark of the new index, and the next refresh would trust it.
func dropStaleEventIDFloor(ctx context.Context, db *sql.DB, schema, table string, anchor baseline.DumpMetadata, captured bool) (baseline.DumpMetadata, error) {
	floor := eventIDFloor(anchor, captured)
	if floor == 0 {
		return anchor, nil
	}
	holds, why, err := eventIDFloorHolds(ctx, db, floor, ParseEventMark(anchor.EventMark))
	if err != nil {
		return anchor, fmt.Errorf("%s.%s: check the event-id floor: %w", schema, table, err)
	}
	if !holds {
		slog.Warn("the snapshot's event-id floor does not name events of this index any more; reading the window without it",
			"schema", schema, "table", table, "floor", floor, "reason", why)
		anchor.LastEventID = 0
	}
	return anchor, nil
}

// eventIDFloorHolds reports whether the ids of the index still name the
// events the anchor's stamp (floor) was taken among (#3527). An index dropped
// and created again starts event_id over from 1, and a floor from the old one
// would then skip every new change below it, with no error.
//
// Every read is by primary key:
//   - The newest id must have reached the floor, always. An index created
//     again and still below it holds no event the floor could name. This
//     also covers a copy an older build updated on such an index: it carried
//     the old stamp beside a fresh mark the new index does name.
//   - The anchor's event mark, written beside the stamp, names one event by
//     id, file and end position. Its row there and another event: the index
//     was created again and has grown past it.
//   - Its row gone: rotation took its hour, or a restarted capture's cleanup
//     deleted it and indexed it again higher up, on this index or on one
//     created again. The newest row left below the mark's id tells them
//     apart: on the same index it was indexed before the mark, so it ends at
//     or before the mark's end in the binary log; on an index created again
//     it is a newer change, after it. Another base name cannot be compared,
//     and is a no. No row below it (rotation took them too): the newest id
//     must have reached the mark's id.
//
// No mark (a file written before marks were, or an index `bintrail index`
// also wrote): an index created again that has already grown past the floor
// is not told from the old one; nothing the file keeps would tell it.
//
// why says, for a no, what was found.
func eventIDFloorHolds(ctx context.Context, db *sql.DB, floor uint64, mark *EventMark) (holds bool, why string, err error) {
	reach := floor
	if mark != nil {
		var file sql.NullString
		var end sql.NullInt64
		err := db.QueryRowContext(ctx, `SELECT binlog_file, end_pos FROM binlog_events WHERE event_id = ?`, mark.ID).Scan(&file, &end)
		switch {
		case err == nil:
			if !file.Valid || !end.Valid || file.String != mark.File || uint64(end.Int64) != mark.End {
				return false, fmt.Sprintf("event %d, which the snapshot's event mark names as %s:%d, is now %s:%d (the index was created again?)",
					mark.ID, mark.File, mark.End, file.String, end.Int64), nil
			}
		case errors.Is(err, sql.ErrNoRows):
			var prev indexedEvent
			err := db.QueryRowContext(ctx, `SELECT event_id, binlog_file, end_pos FROM binlog_events
				WHERE event_id < ? AND binlog_file IS NOT NULL AND end_pos IS NOT NULL
				ORDER BY event_id DESC LIMIT 1`, mark.ID).Scan(&prev.id, &prev.file, &prev.end)
			switch {
			case err == nil:
				if BinlogBaseName(prev.file) != BinlogBaseName(mark.File) ||
					!(query.BinlogPos{File: prev.file, Pos: prev.end}).AtOrBefore(query.BinlogPos{File: mark.File, Pos: mark.End}) {
					return false, fmt.Sprintf("event %d, the snapshot's event mark, is gone, and event %d below it ends at %s, after the mark's %s:%d (the index was created again?)",
						mark.ID, prev.id, prev, mark.File, mark.End), nil
				}
			case !errors.Is(err, sql.ErrNoRows):
				return false, "", fmt.Errorf("read the event before the snapshot's event mark: %w", err)
			}
			reach = max(reach, mark.ID)
		default:
			return false, "", fmt.Errorf("read the event the snapshot's event mark names: %w", err)
		}
	}
	var newest sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT MAX(event_id) FROM binlog_events`).Scan(&newest); err != nil {
		return false, "", fmt.Errorf("read the newest event id: %w", err)
	}
	if !newest.Valid || uint64(newest.Int64) < reach {
		return false, fmt.Sprintf("the newest event id in the index is %d, below %d, so it cannot be confirmed that the index still holds the events the floor names", newest.Int64, reach), nil
	}
	return true, "", nil
}

// lastEventIDFor is what a fold stamps as baseline.MetaKeyLastEventID: the
// highest id it applied, or, for a window that applied none, the anchor's own
// value carried forward — and nothing at all unless a stream wrote the index
// (see eventIDFloor). Never lower than the anchor's: a floor must not move
// backwards, and a fold reads only events after its anchor.
func lastEventIDFor(fold *foldResult, anchor baseline.DumpMetadata, streamCaptured bool) uint64 {
	if !streamCaptured {
		return 0
	}
	if fold != nil && fold.LastEventID > anchor.LastEventID {
		return fold.LastEventID
	}
	return anchor.LastEventID
}

// prepareMerge reads the baseline's column list and runs the two schema-drift
// guards that must fire BEFORE any output file is opened, so a refused table
// leaves nothing on disk. Shared by both output formats — the drift they detect
// is a property of the reconstruction, not of the artifact it is written into,
// and a guard that ran for one format only would make the other silently wrong.
//
// A spilled fold (#1107) is the exception for #602: its change map is empty
// here, so that guard runs per pass inside the merge, after the writer opened
// and possibly after earlier passes wrote rows. The changed-rows refusal of a
// group over the limit is found the same way, when its pass comes. The
// writers' discard still leaves nothing behind, but either refusal can come
// late in a long run.
func prepareMerge(ctx context.Context, in mergeInput) ([]string, error) {
	colNames, err := readBaselineColumns(ctx, in.LocalBaselinePath, in.DuckDBTuning)
	if err != nil {
		return nil, fmt.Errorf("read baseline columns: %w", err)
	}

	// Fail loud on a column ADDED after the baseline (#602). This path projects
	// every emitted row onto the baseline column set and carries the baseline's
	// CREATE TABLE as the schema; it does not reconstruct intermediate DDL. So a
	// delta event's row_after key absent from the baseline columns would be
	// dropped silently (its value never reaches the output). Refuse instead, the
	// same fail-loud choice the supportedPKType guard in ReconstructTable makes:
	// a warning isn't enough because an operator running --log-level error would
	// not see it and would get output silently missing a column.
	// A STORED/VIRTUAL generated column is absent from the baseline BY DESIGN:
	// `bintrail baseline` (mydumper) leaves it out of the dump because the
	// server refuses an explicit value for it, while every ROW image carries
	// it. Without this exclusion the first fold over any table with such a
	// column that had a row event in the window refused with ErrSchemaChanged
	// (#1624), and on a schedule with the full-backup opt-in on that refusal
	// fell back to a FULL backup at every slot. Dropping the value is the
	// right thing: the server recomputes it on load, and the baseline never
	// held it (baseline.parseSchemaFrom leaves it out of the columns it reads
	// the dump with).
	if err := checkPostBaselineColumns(in, in.Changes, colNames); err != nil {
		return nil, err
	}

	// Fail loud on a baseline column DROPPED after the baseline (#843), the
	// symmetric direction of the #602 guard above: post-drop delta events stop
	// carrying the column in row_after, so projecting them onto the baseline
	// columns would NULL-fill it while never-touched pass-through rows keep
	// the pre-drop value — one artifact mixing two schema epochs (a state that
	// never existed) under a CREATE TABLE that still declares the column.
	// Column ABSENCE from the image is the signal (binlog_row_image=FULL is a
	// hard requirement, so an after-image always carries every column live at
	// event time); a genuinely-NULL value is present in the map with a nil value
	// and passes through untouched. Aggregated over the whole change map — not
	// the old per-row×column slog.Warn.
	missing := droppedBaselineColumns(in.ImageColumns, in.SawImage, colNames)
	if in.Dropped != nil && len(missing) > 0 {
		// The columns dropped inside the window are expected to be absent
		// from the images after the DROP (#3749); only they are.
		kept := missing[:0]
		for _, col := range missing {
			if !in.Dropped.has(col) {
				kept = append(kept, col)
			}
		}
		missing = kept
	}
	if in.Renamed != nil && len(missing) > 0 {
		// A column renamed inside the window is absent, under its old name,
		// from the images after the rename (#3749); only those are.
		kept := missing[:0]
		for _, col := range missing {
			if !in.Renamed.hasFrom(col) {
				kept = append(kept, col)
			}
		}
		missing = kept
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf(
			"full-table reconstruct: %s.%s has baseline column(s) %s absent from delta-event row images "+
				"(dropped from the source table after the baseline snapshot); emitting would mix schema epochs — "+
				"rows touched after the drop would carry NULL while never-touched rows keep the pre-drop value — "+
				"re-run `bintrail baseline` to capture a snapshot of the current schema: %w",
			in.Schema, in.Table, strings.Join(missing, ", "), ErrSchemaChanged)
	}
	return colNames, nil
}

// checkPostBaselineColumns is prepareMerge's #602 guard over one change map:
// the whole fold's in memory, or one pass's in a spilled merge (#1107), where
// the fold's own map is empty.
func checkPostBaselineColumns(in mergeInput, changes map[string]*query.ResultRow, colNames []string) error {
	extra := postBaselineColumnsOf(changes, colNames, in.Packed)
	if in.Added != nil && len(extra) > 0 {
		// The columns added inside the window are expected in the images
		// after the ADD (#3520); only they are.
		kept := extra[:0]
		for _, col := range extra {
			if !in.Added.has(col) {
				kept = append(kept, col)
			}
		}
		extra = kept
	}
	if in.Renamed != nil && len(extra) > 0 {
		// And present in them under its new name, which the backup file
		// does not have (#3749).
		kept := extra[:0]
		for _, col := range extra {
			if !in.Renamed.hasTo(col) {
				kept = append(kept, col)
			}
		}
		extra = kept
	}
	if in.PG && len(in.PGGenerated) > 0 && len(extra) > 0 {
		kept := extra[:0]
		for _, col := range extra {
			if !in.PGGenerated[col] {
				kept = append(kept, col)
			}
		}
		extra = kept
	}
	if gen := generatedColumnsIn(in.CreateTableSQL); len(gen) > 0 && len(extra) > 0 {
		kept := extra[:0]
		var dropped []string
		for _, col := range extra {
			if _, ok := gen[col]; ok {
				if cur, known := in.CurrentGenerated[col]; known && !cur {
					return fmt.Errorf(
						"full-table reconstruct: %s.%s column %s was a generated column when the baseline was taken and is a plain column now; "+
							"the baseline holds no value for it — re-run `bintrail baseline` to capture a snapshot that includes it: %w",
						in.Schema, in.Table, col, ErrSchemaChanged)
				}
				dropped = append(dropped, col)
				continue
			}
			kept = append(kept, col)
		}
		extra = kept
		if len(dropped) > 0 {
			slog.Debug("full-table reconstruct: generated column(s) in delta events left out of the output, the server recomputes them",
				"schema", in.Schema, "table", in.Table, "columns", strings.Join(dropped, ", "))
		}
	}
	if len(extra) > 0 && onlyPeriodColumns(extra, in.CreateTableSQL) {
		// Versioning added (and maybe dropped) inside the window: only the
		// period columns are "new", and the events carrying them are a
		// versioned table's (#2007).
		return fmt.Errorf(
			"full-table reconstruct: %s.%s was system-versioned during part of this window (its events carry the "+
				"period column(s) %s, which the snapshot this starts from does not have); a new full snapshot of the "+
				"table cures this: %w", in.Schema, in.Table, strings.Join(extra, ", "), ErrSchemaChanged)
	}
	if len(extra) > 0 {
		return fmt.Errorf(
			"full-table reconstruct: %s.%s has column(s) %s present in delta events but absent from the baseline schema "+
				"(added after the baseline snapshot); their values cannot be emitted without dropping data silently — "+
				"re-run `bintrail baseline` to capture a snapshot that includes the new column(s): %w",
			in.Schema, in.Table, strings.Join(extra, ", "), ErrSchemaChanged)
	}
	return nil
}

// mergeInput bundles everything mergeBaselineIntoWriter needs. Extracted so
// unit tests can exercise the merge loop without standing up MySQL.
type mergeInput struct {
	LocalBaselinePath string
	CreateTableSQL    string
	// DefinitionFrom is the position of the schema change whose recorded
	// definition CreateTableSQL is (#3757), "" when it is the source's:
	// the file's MetaKeyDefinitionFrom then carries the source's floor.
	DefinitionFrom string
	Schema         string
	Table          string
	PKCols         []metadata.ColumnMeta
	// Added, when set, is the columns added inside the window that this merge
	// fills in (#3520). CreateTableSQL is then the NEW statement, with them;
	// the backup file lacks them, and a row without one gets its fill.
	Added *addedColumnsPlan
	// Dropped, when set, is the columns dropped inside the window that this
	// merge leaves out (#3749). CreateTableSQL is then the NEW statement,
	// without them; the backup file still has them.
	Dropped *droppedColumnsPlan
	// Renamed, when set, is the columns renamed inside the window (#3749).
	// CreateTableSQL is then the NEW statement, with the new names; the
	// backup file and the images from before the rename have the old ones,
	// and each row is written with the value under the new name.
	Renamed *renamedColumnsPlan
	// Narrowings checks each emitted row against the narrowing ALTERs in the
	// window (#2735); nil checks nothing.
	Narrowings *CharsetNarrowings
	// Columns is the table's column metadata from the index's schema
	// snapshot; the mydumper writer reads MariaDB UUID/INET types from it.
	Columns []metadata.ColumnMeta
	// Changes is the completed build side of the merge, as produced by
	// foldEventWindow. Its entries are TRIMMED (retainEvent blanks RowBefore
	// and the query-text fields), which is why no guard reading a before-image
	// may run against this map — see the note above mergeBaselineIntoWriter.
	Changes map[string]*query.ResultRow
	// Packed holds the rows of Changes a PostgreSQL fold put away
	// (foldResult.pgPacked, #3447); nil for every other fold. Each is read
	// through it: such a change's own RowAfter is nil.
	Packed *pgPackedImages
	// Spill holds the changes on disk when the fold passed its in-memory limit
	// (#1107), and Changes is then empty. See mergeCore.Spill.
	Spill *changeSpill
	// LastEventID is stamped as baseline.MetaKeyLastEventID on every file
	// this merge writes (#1720); 0 leaves the key out.
	LastEventID uint64
	// DDLMark is stamped as baseline.MetaKeyDDLMark (#1912); "" leaves it out.
	DDLMark string
	// EventMark is stamped as baseline.MetaKeyEventMark beside Cut (#2160);
	// "" leaves it out. Without a cut the source's own mark is kept with its
	// own position instead.
	EventMark string
	// ImageColumns/SawImage come from foldResult and carry the #843 signal the
	// trimmed Changes map can no longer provide (see droppedBaselineColumns).
	ImageColumns map[string]struct{}
	SawImage     bool
	// CurrentGenerated is the schema snapshot's view of which columns are
	// generated today, keyed by name (absent = the snapshot does not know the
	// column). prepareMerge cross-checks it against the baseline CREATE TABLE:
	// a column the footer calls generated but the snapshot calls plain was
	// converted after the baseline was taken (MySQL allows MODIFY on a STORED
	// generated column), so the baseline holds no value for it and dropping
	// it would lose data. Parquet mode also refuses that shape in
	// checkBaselineSchemaCurrent; mydumper mode has only this check.
	CurrentGenerated map[string]bool
	OutputDir        string
	ChunkSize        int64
	SpaceCheck       func(dir string, need int64) error

	// SnapshotDir / SnapshotAt / Cut / SourceBaseline are set only under
	// OutputFormatParquet and drive mergeBaselineIntoParquet: where the snapshot
	// goes, the instant it is labelled with, the binlog coordinate it is anchored
	// at (nil = index holds no events, so the source baseline's own anchor
	// carries over), and the snapshot it was derived from.
	SnapshotDir string
	SnapshotAt  time.Time
	Cut         *query.BinlogPos
	// CutEventID is the same cut by id, stamped as baseline.MetaKeyCutEventID
	// beside Cut (#3497); 0 leaves it out. Set only on an index a stream alone
	// wrote (FullTableConfig.idOrder).
	CutEventID uint64
	// GapsAllowed: the run was told to go on past what it could not read
	// (AllowGaps), so finding nothing in its window does not mean the table
	// is unchanged through Cut, and no fold cut is claimed (#2592).
	GapsAllowed    bool
	SourceBaseline baselineMeta
	// PG marks a PostgreSQL source (#1596): the columns are the baseline
	// file's own (all text), the PK is joined as text, and the footer is
	// pgSnapshotFileMetadata's. PGCutLSN is where the next run starts (the
	// cut); 0 = nothing folded, the source baseline's floor carries over. Cut
	// stays nil for PostgreSQL: it is a binlog coordinate.
	PG       bool
	PGCutLSN uint64
	// PGDeltaSince is what the footer records as MetaKeyPGDeltaSince
	// (pgRunEnd.foldedDeltaSince); zero = the source baseline's, as written.
	PGDeltaSince time.Time
	// PGGenerated names the STORED generated columns the table's streamed
	// shapes carry (PostgreSQL 18 publish_generated_columns): the baseline
	// never holds them, so a change carrying one is not a column added after
	// it, and the output leaves it out like a MySQL generated column.
	PGGenerated map[string]bool
	// PGRelationNow, when set, is the shape a PostgreSQL merge publishes in
	// place of the source baseline's: that one with the columns Added fills
	// in appended (#3533). The file is still checked against its own.
	PGRelationNow string
	// FoldedFrom is when the state this run folds last came from a real read
	// of the source, and how many folds since (#1570). Every file the run
	// writes stamps FoldedFrom.Next(). NOT derived from SourceBaseline: with
	// table deltas the fold count lives on the chain's newest pair, which
	// SourceBaseline does not carry (baseline.ChainSourceRead). The zero value
	// stamps nothing, which reads back as not on record: a caller that forgets
	// it makes the chain unknown, never fresher than it is.
	FoldedFrom baseline.SourceRead
	// AddedValuesChecked says the state this run folds holds no value of an
	// added column as the index stores it (#3836, addedValuesChecked), so
	// the file is stamped baseline.MetaKeyAddedValuesChecked.
	AddedValuesChecked bool
	// CaptureGap is the permanent-loss finding this run OVERRODE under
	// AllowGaps, or nil when the window was verifiably clean. Non-nil means the
	// emitted snapshot is knowingly incomplete and must say so in its metadata.
	CaptureGap *CaptureGap

	// DuckDBTuning sets the resource budget for the DuckDB sessions this
	// function opens (readBaselineColumns, mergeBaselineImages) (#842). Zero
	// value → the container-safe default; see effectiveDuckDBTuning.
	DuckDBTuning duckdbutil.Tuning
}

// mergeBaselineIntoWriter streams the local baseline Parquet via DuckDB,
// applies the change map to produce the final row set, and writes the result
// through a MydumperWriter. Updates counters on rep in place. Drains the
// Changes map: after this function returns, entries still present are rows
// that were NOT found in the baseline (appended as new INSERTs).
//
// The actual merge is delegated to mergeBaselineImages so the same logic
// backs both this writer path and the shim's in-memory full-table _snapshot
// path (SnapshotFullTableImages). This function is the thin writer wrapper:
// it owns the MydumperWriter and turns each emitted row map into an ordered
// tuple the writer expects.
//
// Error-path cleanup (#1162): on a non-nil return the deferred Discard
// unlinks everything this table's writer created — the in-progress chunk,
// already-rotated chunks, and the schema file — so a failed table leaves no
// artifacts on disk. Close would instead FINALIZE the current chunk
// (terminating semicolon, flush, keep the file), leaving a syntactically
// valid, loadable chunk holding a PREFIX of the table, with the run-level
// _INCOMPLETE marker as the only signal — one that myloader and
// `cat out/*.sql | mysql` never read. The guards that predate the writer
// opening — #602, #843 — refuse before any file exists; a per-row guard like
// #1158 fires mid-scan and cannot, which is what makes the discard necessary.
// The writer tracks only its own table's files, so sibling tables' completed
// output in the same OutputDir is never touched.
//
// GUARD PLACEMENT (#1097) — read before adding a check here.
//
// The two guards that inspect an event's BEFORE-image — #592 (residual
// unresolved-TOAST marker) and #782 (PK-changing UPDATE) — used to run at the
// top of this function, against in.Changes. They do not, and must not, any
// more: the map handed in by ReconstructTable is trimmed (retainEvent blanks
// RowBefore so a streamed page can be released), so a before-image check
// against it would find nothing to look at, return "clean" on every input, and
// still read like a guard at the call site. That is a worse state than having
// no guard at all.
//
// Both now run per event inside foldEventWindow, on the untrimmed event, before
// it is ever folded — which is also strictly stronger for #782: the map only
// held the surviving last event per PK, so a PK-changing UPDATE whose old key a
// later event reused was invisible to a map scan. Since #2501 the #782 check
// there is not a refusal but a split: the map this function receives holds a
// PK-changing UPDATE as a DELETE entry under the old key and an INSERT entry
// under the new one, each ordered against the other changes of its key, so
// the merge below needs no notion of a moved row — a base row whose key is
// dead is skipped, a key the base lacks is appended. The map-level helpers
// (checkChangesToast, pkChangingUpdate) still exist for the callers whose maps
// DO carry before-images and keep refusing (the shim's _snapshot path and
// verify); they are simply not applicable to this one.
func mergeBaselineIntoWriter(ctx context.Context, in mergeInput, rep *TableReport) (retErr error) {
	colNames, err := prepareMerge(ctx, in)
	if err != nil {
		return err
	}

	mw, err := NewMydumperWriter(in.OutputDir, in.Schema, in.Table, colNames, in.ChunkSize)
	if err != nil {
		return fmt.Errorf("open mydumper writer: %w", err)
	}
	mw.spaceCheck = in.SpaceCheck
	if err := checkMariaDBFixedTypesAgree(in.CreateTableSQL, in.Columns, in.Schema, in.Table); err != nil {
		return err
	}
	mw.SetColumnTypes(in.Columns)
	// Success finalizes via the explicit Close below (before capturing
	// rep.Files); ANY error return instead discards every file this writer
	// wrote — see the #1162 note in the function comment. The discard also
	// covers a failed explicit Close: its rotated chunks are complete files,
	// but the table as a whole is not, and a partial table must leave nothing
	// behind. A removal failure is logged, never returned — it must not
	// shadow the error that triggered the abort.
	defer func() {
		if retErr == nil {
			return
		}
		if derr := mw.Discard(); derr != nil {
			slog.Warn("could not remove partial mydumper output for failed table",
				"schema", in.Schema, "table", in.Table, "error", derr)
		}
	}()

	if err := mw.WriteSchema(in.CreateTableSQL); err != nil {
		return err
	}

	// BLOB/TEXT base64 of the delta-event after-images is already decoded by
	// the caller (DecodeEventBinaries, run epoch-aware over the full events
	// slice before the Changes map was built, #668) — in.Changes entries alias
	// those same event structs. Baseline pass-through rows are untouched here:
	// their TEXT values arrive from the DuckDB scan as Go strings and must NOT
	// be decoded (#660).

	// emit re-orders each emitted row map into the baseline Parquet column
	// order the writer was constructed with. For baseline pass-through rows
	// the map is keyed by exactly those columns (so rowAfterOrdered is an
	// order-preserving identity); for event after-images it aligns the
	// event's row_after to the baseline schema — drift in either direction
	// was already refused up front (#602/#843), so the alignment is total.
	stats, err := mergeBaselineImages(ctx, mergeCore{
		LocalBaselinePath: in.LocalBaselinePath,
		Schema:            in.Schema,
		Table:             in.Table,
		PKCols:            in.PKCols,
		Changes:           in.Changes,
		Packed:            in.Packed,
		Spill:             in.Spill,
		Narrowings:        in.Narrowings,
		CheckPass: func(m map[string]*query.ResultRow) error {
			return checkPostBaselineColumns(in, m, colNames)
		},
		DuckDBTuning: in.DuckDBTuning,
	}, func(rowMap map[string]any) error {
		return mw.WriteRow(rowAfterOrdered(rowMap, colNames, in.Schema, in.Table))
	})
	if err != nil {
		return err
	}
	rep.BaselineRows = stats.BaselineRows
	rep.UpdatesApplied = stats.UpdatesApplied
	rep.InsertsEmitted = stats.InsertsEmitted
	rep.DeletesSkipped = stats.DeletesSkipped

	// Close explicitly to promote close errors into the happy-path return
	// value (the deferred Close above is a no-op after this succeeds, and
	// a no-op from an already-closed writer is safe).
	if err := mw.Close(); err != nil {
		return fmt.Errorf("close mydumper writer: %w", err)
	}
	rep.Files = mw.Files()
	rep.RowsWritten = mw.Rows()
	return nil
}

// mergeCore is the writer-agnostic input to mergeBaselineImages.
type mergeCore struct {
	LocalBaselinePath string
	Schema            string
	Table             string
	PKCols            []metadata.ColumnMeta
	Changes           map[string]*query.ResultRow
	// Packed is mergeInput.Packed: the rows of Changes a PostgreSQL fold put
	// away, decoded as each is emitted. nil for every other caller.
	Packed *pgPackedImages
	// RefuseRowless makes a change that is not a DELETE and leaves no row an
	// error instead of a logged skip: set by the PostgreSQL writers, whose
	// fold puts rows away (#3447). There a change with no row is a row that
	// was put away and not handed in, or an image the index could not
	// read, and skipping it would drop an updated row with nothing to say
	// so. A MySQL or MariaDB merge keeps the logged skip.
	RefuseRowless bool
	// Spill, when set, holds the changes on disk instead of Changes (#1107):
	// the merge then runs in passes, each over the groups that fit under the
	// fold's in-memory limit. See changespill.go.
	Spill *changeSpill
	// CheckPass runs on each pass's changes before that pass scans the
	// baseline. Required with Spill: the writers' #602 added-column guard reads
	// the change map, which a spilled fold leaves empty, so it has to run on
	// each pass's map instead. A spilled merge without it refuses.
	CheckPass func(map[string]*query.ResultRow) error
	// PGTextPK skips the MySQL PK canonicalizer for a PostgreSQL source (text
	// PK on both baseline and delta sides). See SnapshotFullTableInput.PGTextPK.
	PGTextPK bool
	// Narrowings, when set, checks every row before it is emitted against the
	// narrowing ALTERs in the window (#2735, CharsetNarrowings.CheckRow). nil
	// checks nothing and costs nothing per row.
	Narrowings *CharsetNarrowings
	// DuckDBTuning sets the resource budget for the DuckDB session this
	// function opens to scan the baseline (#842). Zero value → the
	// container-safe default; see effectiveDuckDBTuning.
	DuckDBTuning duckdbutil.Tuning
}

// mergeStats counts what mergeBaselineImages did, for the offline
// TableReport. The shim path ignores it.
type mergeStats struct {
	BaselineRows   int64
	UpdatesApplied int64
	InsertsEmitted int64
	DeletesSkipped int64
	// Passes is how many baseline scans a spilled merge made (#1107); 0 for
	// a merge held in memory.
	Passes int
}

// mergeBaselineImages streams the local baseline Parquet via DuckDB, applies
// the change map, and calls emit once per row of the reconstructed table, in
// baseline Parquet column order:
//
//   - a baseline row not present in Changes is emitted as-is (pass-through);
//   - a baseline row whose PK is in Changes is emitted as the event's
//     row_after image (UPDATE/INSERT wins over the baseline), or skipped
//     entirely when the latest event is a DELETE;
//   - PKs left in Changes after the baseline scan are post-snapshot inserts
//     (rows that did not exist at baseline time) and are emitted last, in
//     deterministic PK order.
//
// The emitted map is keyed by column name. Pass-through rows carry the
// baseline's values verbatim (DuckDB scan types — time.Time, []byte, …);
// event rows carry the binlog event's row_after (JSON-decoded). Callers that
// build a wire resultset normalise the values; the writer path re-orders them.
// emit returning a non-nil error stops the merge and propagates that error
// (used by the shim to enforce its row cap). Drains in.Changes.
//
// This is the shared core for both the offline `bintrail reconstruct` writer
// (mergeBaselineIntoWriter) and the shim full-table _snapshot path
// (SnapshotFullTableImages, via runSnapshotFullTable), so the two reconstruction
// surfaces can never drift in the merge ALGORITHM (baseline/event matching,
// ordering, drain). Per-value decoding is NOT done here — every caller decodes
// its own Changes map before it ever reaches this function: the writer caller
// upstream in ReconstructTable, on the full events slice before the Changes
// map is even built (DecodeEventBinaries, #668); the shim caller upstream in
// runSnapshotFullTable, via mapEventImages (#661); `verify`'s callers
// (reconstructDigest and ExplainBaselinePairMismatch) the same way, upstream
// of their own Changes map builds (#672). Every SnapshotFullTableImages caller
// now decodes before this function ever sees a value.
func mergeBaselineImages(ctx context.Context, in mergeCore, emit func(map[string]any) error) (mergeStats, error) {
	var stats mergeStats
	if in.Spill != nil && in.CheckPass == nil {
		return stats, fmt.Errorf("internal: %s.%s would merge its changes from disk without the per-pass column check", in.Schema, in.Table)
	}
	// A spilled merge reads only the disk: a change still in the map would be
	// dropped without a word.
	if in.Spill != nil && len(in.Changes) > 0 {
		return stats, fmt.Errorf("internal: %s.%s has %d changes in memory beside the ones on disk, which the merge would drop", in.Schema, in.Table, len(in.Changes))
	}

	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		return stats, fmt.Errorf("open duckdb: %w", err)
	}
	defer ddb.Close()
	applyDuckDBTuning(ctx, ddb, in.DuckDBTuning)

	warnUndetectableBinaryPK(in.Schema, in.Table, in.PKCols)

	if in.Spill != nil {
		err := mergeSpilledPasses(ctx, ddb, in, emit, &stats)
		return stats, err
	}
	if err := scanBaselinePass(ctx, ddb, in, in.Changes, nil, emit, &stats); err != nil {
		return stats, err
	}
	err = emitLeftoverChanges(in, in.Changes, emit, &stats)
	return stats, err
}

// mergeSpilledPasses is the merge over a fold whose changes went to disk
// (#1107). It takes the groups a pass at a time (changeSpill.eachPass) and
// runs each pass: the per-pass check,
// one scan of the baseline limited to the pass's groups, and that pass's
// leftover inserts. Every group belongs to exactly one pass, empty ones
// included, so every baseline row is emitted exactly once.
//
// What differs from the in-memory merge is only the ORDER of the output: rows
// come grouped by pass, and each pass's inserts follow its own scan. Nothing
// that reads a backup depends on row order (verify's digest is
// order-independent). It does cost lookups: rows written in pass order spread
// every row group over the whole key range, so a later single-row read of that
// snapshot, or of one folded from it, prunes fewer row groups.
func mergeSpilledPasses(ctx context.Context, ddb *sql.DB, in mergeCore, emit func(map[string]any) error, stats *mergeStats) error {
	passes, err := in.Spill.eachPass(ctx, func(pass map[string]*query.ResultRow, owns *[spillBuckets]bool) error {
		if err := in.CheckPass(pass); err != nil {
			return err
		}
		if err := scanBaselinePass(ctx, ddb, in, pass, owns, emit, stats); err != nil {
			return err
		}
		return emitLeftoverChanges(in, pass, emit, stats)
	})
	stats.Passes += passes
	if err != nil {
		return err
	}
	slog.Info("reconstruct: merged the changes from disk", "schema", in.Schema, "table", in.Table, "passes", stats.Passes)
	return nil
}

// scanPageRows is how many baseline rows one query of the merge's read asks
// for (#2207). duckdb-go runs a query to a materialized result, so one
// SELECT * over the file held the whole table, decoded, in memory that
// DuckDB's memory_limit does not cover; on a large table that was most of a
// rewrite's peak. A page is 500,000 rows, the row group files of a MySQL
// server were written with before #3655; a file written since, or by DuckDB
// (a base with its chain applied, a download), has groups of 122,880 rows,
// so a page spans a few. It is its own number, not the writer's: it bounds
// the read's memory, and every file already written has 500,000-row groups,
// which a smaller page would decode several times over. Zero or less reads
// the file in one query.
// A variable so tests can page a small file.
var scanPageRows int64 = defaultScanPageRows

const defaultScanPageRows = 500_000

// scanBaselinePass streams the local baseline Parquet once and applies
// changes to it. owns, when set, limits the pass to the baseline rows whose
// key falls in the groups it marks (a spilled merge, #1107); nil is the whole
// table. Matched entries are removed from changes.
//
// The file is read in pages of scanPageRows rows, in file order, so the rows
// come out in the order a single query returns them. The read ends on the row
// count the file's footer declares, never on the rows emitted (the pass filter
// and deletes emit fewer), and a read that returns another count fails.
func scanBaselinePass(ctx context.Context, ddb *sql.DB, in mergeCore, changes map[string]*query.ResultRow,
	owns *[spillBuckets]bool, emit func(map[string]any) error, stats *mergeStats) error {
	lit := "'" + strings.ReplaceAll(duckdbutil.FileGlob(in.LocalBaselinePath), "'", "''") + "'"
	total, paged, err := baselineScanPages(ctx, ddb, lit, in.Schema, in.Table)
	if err != nil {
		return err
	}
	if !paged {
		if scanPageRows > 0 {
			slog.Warn("reading a backup file in one query, not by pages: the table has a column named file_row_number, so the read is not bounded in memory",
				"schema", in.Schema, "table", in.Table)
		}
		star := "*"
		if in.PGTextPK {
			star = baseline.PGAllTextSQL("")
		}
		_, err := scanBaselineQuery(ctx, ddb, "SELECT "+star+" FROM parquet_scan("+lit+")", in, changes, owns, emit, stats)
		return err
	}
	// A PostgreSQL file's columns are read as PostgreSQL's text, whether
	// the file holds them as text or stores some typed (#3315): the fold
	// writes text, and its rows that no change touches are the file's own.
	star := "* EXCLUDE (file_row_number)"
	if in.PGTextPK {
		star = baseline.PGAllTextSQL("", "file_row_number")
	}
	var read int64
	for lo := int64(0); lo < total; lo += scanPageRows {
		q := fmt.Sprintf("SELECT %s FROM read_parquet(%s, file_row_number = true) "+
			"WHERE file_row_number >= %d AND file_row_number < %d", star, lit, lo, lo+scanPageRows)
		n, err := scanBaselineQuery(ctx, ddb, q, in, changes, owns, emit, stats)
		if err != nil {
			return err
		}
		read += n
	}
	if read != total {
		return fmt.Errorf("read %d rows of the %d the backup file of %s.%s declares", read, total, in.Schema, in.Table)
	}
	// The loop ends on the footer's count, and so does the check above. A
	// footer that declares fewer rows than its row groups hold would pass
	// both while the rows past it never reach the rewritten file; a single
	// query reads by row group and returns them. Ask whether any row lies
	// beyond the count.
	var beyond int64
	if err := ddb.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM read_parquet(%s, file_row_number = true) WHERE file_row_number >= %d", lit, total)).Scan(&beyond); err != nil {
		return fmt.Errorf("check the end of the backup file of %s.%s: %w", in.Schema, in.Table, err)
	}
	if beyond != 0 {
		return fmt.Errorf("the backup file of %s.%s holds %d rows past the %d its footer declares", in.Schema, in.Table, beyond, total)
	}
	return nil
}

// baselineScanPages says whether the merge reads the file at lit by pages,
// and the row count its footer declares. A table with a column named
// file_row_number (any case) is read in one query, unbounded as before: DuckDB
// refuses the file_row_number option on such a file.
func baselineScanPages(ctx context.Context, ddb *sql.DB, lit, schema, table string) (total int64, paged bool, err error) {
	if scanPageRows <= 0 {
		return 0, false, nil
	}
	if err := ddb.QueryRowContext(ctx, "SELECT num_rows FROM parquet_file_metadata("+lit+")").Scan(&total); err != nil {
		return 0, false, fmt.Errorf("read the row count of the backup file of %s.%s: %w", schema, table, err)
	}
	var clash int
	if err := ddb.QueryRowContext(ctx, "SELECT count(*) FROM parquet_schema("+lit+") WHERE lower(name) = 'file_row_number'").Scan(&clash); err != nil {
		return 0, false, fmt.Errorf("read the columns of the backup file of %s.%s: %w", schema, table, err)
	}
	return total, clash == 0, nil
}

// scanBaselineQuery runs one query of the baseline read and applies changes
// to its rows; read is how many rows the query returned.
func scanBaselineQuery(ctx context.Context, ddb *sql.DB, q string, in mergeCore, changes map[string]*query.ResultRow,
	owns *[spillBuckets]bool, emit func(map[string]any) error, stats *mergeStats) (read int64, err error) {
	drows, err := ddb.QueryContext(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("duckdb baseline query: %w", err)
	}
	defer drows.Close()

	dcols, err := drows.Columns()
	if err != nil {
		return read, fmt.Errorf("duckdb columns: %w", err)
	}

	scan := make([]any, len(dcols))
	ptrs := make([]any, len(dcols))
	for i := range scan {
		ptrs[i] = &scan[i]
	}

	for drows.Next() {
		if err := drows.Scan(ptrs...); err != nil {
			return read, fmt.Errorf("scan baseline row: %w", err)
		}
		read++
		// zipMap reads the scanned values into a fresh map; database/sql
		// clones []byte into the *any destinations and reassigns (never
		// mutates) scan[i] on the next Next(), so the map is safe to retain
		// past this iteration — which the shim relies on when it buffers
		// emitted rows.
		rowMap := zipMap(dcols, scan)
		// Canonicalise PK values before hashing so they match what the
		// indexer stored in binlog_events.pk_values. Without this,
		// DATETIME/TIMESTAMP PKs silently miss the change map because
		// DuckDB returns time.Time while the indexer stored a
		// go-mysql-formatted string (#212). canonicalizePKMap does not
		// mutate rowMap, so the emitted pass-through row keeps its original
		// values.
		// PostgreSQL: baseline COPY text and delta pgoutput text are the same
		// bytes, so the PK match is string-identity — skip the MySQL DATA_TYPE
		// canonicalizer, which errors on PG's empty DATA_TYPE token. MySQL still
		// canonicalizes (DuckDB returns time.Time for a DATETIME/TIMESTAMP PK,
		// which must become the indexer's stored string, #212).
		pkMap := rowMap
		if !in.PGTextPK {
			var err error
			if pkMap, err = canonicalizePKMap(rowMap, in.PKCols); err != nil {
				return read, fmt.Errorf("canonicalize baseline PK for %s.%s: %w", in.Schema, in.Table, err)
			}
		}
		pk := event.BuildPKValues(in.PKCols, pkMap)

		// Before deciding what claims this row, check the ONE other spelling
		// its key could carry (#1158) — see altFixedBinaryPK.
		//
		// Hoisted above the branch on purpose. changes is keyed by STRING,
		// so two spellings of one logical row are two INDEPENDENT entries: an
		// entry under the canonical spelling would send this row down the
		// claimed branch while a sibling entry under the alternate one
		// survives the scan and lands in the leftover tail, where a DELETE is
		// dropped without a word. Checking only the unclaimed branch would
		// leave exactly the resurrection this guard exists to stop.
		//
		// In a spilled merge the two spellings hash to different groups, so
		// they can be merged in different passes. The lookup therefore runs in
		// the pass that holds the ALTERNATE's group, whichever pass owns the
		// row itself; above the ownership skip for that reason.
		if alt, ok := altFixedBinaryPK(in.PKCols, pkMap); ok && (owns == nil || owns[spillBucket(alt)]) {
			if ev, pending := changes[alt]; pending {
				return read, pkSpellingJoinErr(in.Schema, in.Table, pk, alt, ev.EventType)
			}
		}
		if owns != nil && !owns[spillBucket(pk)] {
			continue
		}

		if ev, ok := changes[pk]; ok {
			delete(changes, pk)
			switch ev.EventType {
			case event.EventDelete:
				stats.DeletesSkipped++
				continue
			case event.EventUpdate, event.EventInsert:
				// A row a PostgreSQL fold put away, decoded; read once, so
				// let go of here, as the change is above.
				after, err := in.Packed.image(pk, ev)
				if err != nil {
					return read, err
				}
				in.Packed.forget(pk, ev)
				// Defensive: a non-DELETE event with nil RowAfter would
				// otherwise emit an all-NULL tuple. This indicates a
				// corrupt event or parser bug, not a normal code path.
				if after == nil {
					if in.refusesRowless() {
						return read, rowlessChangeErr(in.Schema, in.Table, pk, ev)
					}
					slog.Error("event has nil RowAfter; skipping to avoid emitting all-NULL tuple",
						"schema", in.Schema, "table", in.Table, "pk", pk,
						"event_type", ev.EventType, "event_id", ev.EventID)
					continue
				}
				if err := in.Narrowings.CheckRow(after, ev); err != nil {
					return read, err
				}
				if err := emit(after); err != nil {
					return read, err
				}
				stats.UpdatesApplied++
			}
		} else {
			if err := in.Narrowings.CheckRow(rowMap, nil); err != nil {
				return read, err
			}
			if err := emit(rowMap); err != nil {
				return read, err
			}
			stats.BaselineRows++
		}
	}
	if err := drows.Err(); err != nil {
		return read, fmt.Errorf("iterate baseline rows: %w", err)
	}
	return read, nil
}

// emitLeftoverChanges appends the events for PKs that weren't in the baseline
// (rows inserted after the snapshot). Deterministic order: sort by PK string so
// tests can assert on the output without flakiness.
func emitLeftoverChanges(in mergeCore, changes map[string]*query.ResultRow, emit func(map[string]any) error, stats *mergeStats) error {
	newPKs := make([]string, 0, len(changes))
	for pk := range changes {
		newPKs = append(newPKs, pk)
	}
	sort.Strings(newPKs)
	for _, pk := range newPKs {
		ev := changes[pk]
		if ev.EventType == event.EventDelete {
			continue
		}
		after, err := in.Packed.image(pk, ev)
		if err != nil {
			return err
		}
		if after == nil {
			if in.refusesRowless() {
				return rowlessChangeErr(in.Schema, in.Table, pk, ev)
			}
			slog.Error("event has nil RowAfter; skipping to avoid emitting all-NULL tuple",
				"schema", in.Schema, "table", in.Table, "pk", pk,
				"event_type", ev.EventType, "event_id", ev.EventID)
			continue
		}
		if err := in.Narrowings.CheckRow(after, ev); err != nil {
			return err
		}
		if err := emit(after); err != nil {
			return err
		}
		stats.InsertsEmitted++
	}
	return nil
}

// SnapshotFullTableInput drives SnapshotFullTableImages.
type SnapshotFullTableInput struct {
	// BaselinePath is the baseline Parquet path from FindBaseline — either a
	// local path or an s3:// URL (downloaded to a temp file before merge).
	BaselinePath string
	Schema       string
	Table        string
	// PKCols are the table's primary-key column metas, used to canonicalize
	// baseline PK values so they match the indexer's pk_values strings. The
	// caller is expected to have guarded every PKCol with SupportedPKType.
	PKCols []metadata.ColumnMeta
	// Changes maps pk_values string → the latest binlog event for that PK in
	// (baseline, AsOf]. Drained by the merge.
	Changes map[string]*query.ResultRow
	// Events is the RAW event slice Changes was folded from, for the
	// window-complete #782 PK-change guard. Callers fetching LimitPerPK=1 (shim
	// `_snapshot`, verify) hand a slice already collapsed to the latest event
	// per PK by the query, so their detection is bounded by that fetch; nil
	// falls back to the map-only backstop (pkChangingUpdate).
	Events []query.ResultRow
	// PGTextPK marks a PostgreSQL source: the baseline Parquet and the delta
	// pk_values BOTH store every column as raw text (pgbaseline COPY text ==
	// pgoutput text), so the PK match is string-identity — skip the MySQL
	// DATA_TYPE canonicalizer, which errors on PG's empty DATA_TYPE token. A
	// caller that sets this must have skipped the SupportedPKType precondition
	// accordingly. Zero value (false) preserves the MySQL path verbatim.
	PGTextPK bool
	// Narrowings, from FindCharsetNarrowings over the same window, refuses a
	// row carrying a value a narrowing ALTER replaced with '?' (#2735). nil
	// checks nothing: verify, which compares with a real read, sets none.
	Narrowings *CharsetNarrowings
	// DuckDBTuning sets the resource budget for the DuckDB sessions this call
	// opens (materializeBaselineLocal, mergeBaselineImages) (#842). Zero value
	// → the container-safe default (see effectiveDuckDBTuning) — the right
	// choice for every current caller (shim, verify), which are long-lived or
	// short-lived-but-unbudgeted and were never meant to run host-greedy.
	DuckDBTuning duckdbutil.Tuning
}

// SnapshotFullTableImages reconstructs the full row state of a table at the
// AsOf instant by merging the baseline snapshot with the change map, calling
// emit once per surviving row (baseline column order, values verbatim from
// DuckDB / the binlog event). It is the in-memory sibling of
// mergeBaselineIntoWriter, for the shim's full-table _snapshot path: instead
// of writing mydumper output it streams row maps to the caller, which builds
// the wire resultset and enforces its own row cap (by returning an error from
// emit).
//
// s3:// baselines are downloaded to a temp file first; the temp dir is removed
// before return. Real failures (unreadable baseline, DuckDB error, a PK value
// the canonicalizer can't translate) are returned as errors for the caller to
// surface; the caller decides separately — before calling this — whether a
// missing baseline or an unsupported PK type should instead fall back to a
// binlog-only path.
func SnapshotFullTableImages(ctx context.Context, in SnapshotFullTableInput, emit func(map[string]any) error) error {
	// Residual unchanged-TOAST marker (#592) → refuse before materializing the
	// baseline (possibly an S3 download); see mergeBaselineIntoWriter.
	if err := checkChangesToast(in.Changes); err != nil {
		return err
	}

	// PK-changing UPDATE (#782) → refuse before materializing the baseline, for
	// the same reason as the mydumper writer path: the change map is keyed by
	// the before-image PK, so a changed PK silently duplicates/resurrects rows.
	// Authoritative raw-slice scan first (window-complete when the caller fetched
	// the full window), map backstop second.
	if b, a, ok := pkChangingUpdateInEvents(in.Events, in.PKCols); ok {
		return pkChangingUpdateErr(in.Schema, in.Table, b, a)
	}
	if b, a, ok := pkChangingUpdate(in.Changes, in.PKCols); ok {
		return pkChangingUpdateErr(in.Schema, in.Table, b, a)
	}

	localPath, cleanup, err := materializeBaselineLocal(ctx, in.BaselinePath, in.DuckDBTuning)
	if err != nil {
		return fmt.Errorf("materialize baseline: %w", err)
	}
	defer cleanup()

	_, err = mergeBaselineImages(ctx, mergeCore{
		LocalBaselinePath: localPath,
		Schema:            in.Schema,
		Table:             in.Table,
		PKCols:            in.PKCols,
		Changes:           in.Changes,
		PGTextPK:          in.PGTextPK,
		Narrowings:        in.Narrowings,
		DuckDBTuning:      in.DuckDBTuning,
	}, emit)
	return err
}

// ─── helpers ─────────────────────────────────────────────────────────────────

// checkChangesToast scans a full-table change map for a residual
// unchanged-TOAST marker (#592). Both full-table entry points (the mydumper
// writer and the shim's in-memory _snapshot) call it BEFORE any IO — every
// change is destined for the output (an UPDATE/INSERT overwrites the baseline
// row with its row_after, a leftover change is appended as a new row), so a
// marker anywhere in the map means the output would carry the marker's JSON
// instead of a real value.
func checkChangesToast(changes map[string]*query.ResultRow) error {
	for _, ev := range changes {
		if err := checkEventToast(*ev); err != nil {
			return err
		}
	}
	return nil
}

// pkChangedInEvent reports whether a single event is an UPDATE whose
// before-image primary key differs from its after-image primary key (#782).
// before/after are recomputed from the SAME event's images (not compared
// against the stored map key) so a numeric-representation difference between
// the parser-native stored key and the JSON-decoded images can't produce a
// false positive. Non-UPDATE events, and UPDATEs missing a before OR after
// image (a partial image under an unsupported non-FULL row image), report
// changed=false — this bug needs both PKs.
func pkChangedInEvent(ev *query.ResultRow, pkCols []metadata.ColumnMeta) (before, after string, changed bool) {
	if ev == nil || ev.EventType != event.EventUpdate {
		return "", "", false
	}
	if ev.RowBefore == nil || ev.RowAfter == nil {
		return "", "", false
	}
	b := event.BuildPKValues(pkCols, ev.RowBefore)
	a := event.BuildPKValues(pkCols, ev.RowAfter)
	if b != a {
		return b, a, true
	}
	return "", "", false
}

// pkChangingUpdateInEvents scans the RAW, pre-collapse event slice for a
// PK-changing UPDATE (#782). This is the AUTHORITATIVE, window-complete check.
// The change map every full-table entry point folds events into is keyed by the
// BEFORE-image PK (the parser stores an UPDATE's pk_values from its before
// image, parser.go), so a PK-changing UPDATE whose old key is later reused by
// another event — e.g. `UPDATE pk 1→2; INSERT pk=1` (both stored under key 1) —
// is OVERWRITTEN in the map by that later event and vanishes from a map-only
// scan, silently DROPPING the moved row (pk=2) from the output. Scanning the
// raw slice, before it collapses, sees every event and cannot miss it.
//
// The failure shapes a folded PK-changing UPDATE produces in the merged output:
//
//   - Resurrection: `UPDATE pk 1→2; DELETE pk=2` — the DELETE is keyed by the
//     new PK (2), never colliding with the UPDATE entry (keyed by 1), so the
//     merge emits the pk=2 after-image for a row the DELETE actually removed.
//   - Duplication: `UPDATE pk 1→2; UPDATE pk=2` — pk=2 is emitted twice (once
//     as the first UPDATE's after-image under key 1, once by the second event
//     under key 2), a 1062 that only surfaces at restore time.
//   - Silent drop: `UPDATE pk 1→2; INSERT pk=1` — the map-only scan misses the
//     overwritten UPDATE, so the moved row (pk=2) is never emitted.
//
// The slice is already sorted ascending by (event_timestamp, event_id), so this
// returns the EARLIEST offender deterministically. Its one caller today is
// SnapshotFullTableImages (the shim's `_snapshot` and verify), whose raw slice
// is already collapsed by the query to the latest event per PK (LimitPerPK=1),
// so its detection is bounded by that fetch, not by this scan; the map-scan
// backstop (pkChangingUpdate) follows it. The paged paths (the reconstruct
// dump, the binlog-only fallback, the refresh) stopped passing their events
// here with #1097 — foldPage handles the event itself, since #2501 by
// splitting it (splitPKChange).
func pkChangingUpdateInEvents(events []query.ResultRow, pkCols []metadata.ColumnMeta) (before, after string, found bool) {
	for i := range events {
		if b, a, ok := pkChangedInEvent(&events[i], pkCols); ok {
			return b, a, true
		}
	}
	return "", "", false
}

// pkChangingUpdate scans a COLLAPSED full-table change map for a PK-changing
// UPDATE (#782). It is a cheap BACKSTOP to pkChangingUpdateInEvents (the
// authoritative raw-slice scan): the map is keyed by the before-image PK, so a
// PK-changing UPDATE whose old key was reused by a later event is absent from
// the map entirely and only the raw-slice scan catches it. This map scan still
// catches the common cases where the PK-changing UPDATE is the surviving entry
// for its old key, and guards callers that build a map without a raw slice.
// Iterates in sorted key order for a deterministic first-offender result.
func pkChangingUpdate(changes map[string]*query.ResultRow, pkCols []metadata.ColumnMeta) (before, after string, found bool) {
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if b, a, ok := pkChangedInEvent(changes[k], pkCols); ok {
			return b, a, true
		}
	}
	return "", "", false
}

// pkChangingUpdateErr is the shared fail-loud error the full-table entry points
// return when pkChangingUpdate finds a PK-changing UPDATE (#782).
func pkChangingUpdateErr(schema, table, before, after string) error {
	return fmt.Errorf(
		"full-table reconstruct: %s.%s has a PK-changing UPDATE in the window "+
			"(primary key %q → %q); reconstruct folds events by the before-image "+
			"primary key and cannot safely apply a row whose PK changed — doing so "+
			"would duplicate or resurrect rows in the output. Re-run `bintrail baseline` "+
			"to capture a snapshot at or after the PK change, then reconstruct from there",
		schema, table, before, after)
}

// pkSpellingJoinErr reports a baseline row and a pending event that denote the
// same row under two different key spellings (#1158).
//
// This is a fail-loud guard, not a diagnosis of a data problem: it means
// bintrail's own canonicalization and the spelling in binlog_events.pk_values
// disagree, so the merge is about to emit the baseline row while the event that
// supersedes it sits undrained. The consequences are asymmetric and the DELETE
// one is why this refuses rather than warns:
//
//   - UPDATE/INSERT — the stale baseline row is emitted AND the event is
//     appended as a new PK. A duplicate key, which a restore rejects with
//     error 1062: loud, but only once the dump is being loaded.
//   - DELETE — the event is skipped and the stale baseline row was already
//     emitted, so a row deleted before the target instant is RESURRECTED into
//     the output. Nothing downstream catches that: the dump restores cleanly
//     and is simply wrong.
func pkSpellingJoinErr(schema, table, canonical, alternate string, evType event.EventType) error {
	kind, outcome := "UPDATE/INSERT", "emitted twice"
	if evType == event.EventDelete {
		kind, outcome = "DELETE", "kept alive past its DELETE"
	}
	return fmt.Errorf(
		"baseline merge: %s.%s has a baseline row keyed %q while an undrained %s event for the same row "+
			"is keyed %q — the two spellings of a fixed BINARY(n) key (padded on storage, trailing-0x00-stripped in "+
			"the binlog row image) are not being reconciled, so this row would be %s in the reconstructed row set. "+
			"First check that the schema snapshot matches the live column type (`bintrail snapshot`): a snapshot "+
			"saying BINARY(n) for a column since ALTERed to VARBINARY(n) produces this same disagreement and is "+
			"fixed by re-snapshotting. Otherwise this is a bintrail canonicalization fault — please report it with "+
			"the table's PK definition",
		schema, table, canonical, kind, alternate, outcome)
}

// warnUndetectableBinaryPK reports, once per table, that a fixed-binary PK
// column carries no declared width so the #1158 key-spelling guard cannot run
// for it. The CANONICAL key is unaffected — canonicalizePKValue trims without
// reading the width — so this is not a correctness warning about the output; it
// says the detector is off, which matters because the failure it detects is the
// silent one. Mirrors the pre-#212 DATETIME-precision warning above.
func warnUndetectableBinaryPK(schema, table string, pkCols []metadata.ColumnMeta) {
	for _, c := range pkCols {
		if !strings.EqualFold(strings.TrimSpace(c.DataType), "binary") {
			continue
		}
		if FixedBinaryWidth(c.ColumnType) != 0 {
			continue
		}
		slog.Warn("BINARY primary-key column has no column_type in the schema snapshot; the key-spelling guard (#1158) "+
			"is disabled for this table — a baseline row and its event keyed under different spellings would go "+
			"undetected. Re-run `bintrail snapshot` to capture column_type",
			"schema", schema, "table", table, "column", c.Name)
	}
}

// ErrChangesOnly marks a table refused because it has no snapshot to start
// from and the caller did not ask for changes-only output. It is deliberately
// not ErrNoBaseline: nothing should answer it by looking somewhere else.
var ErrChangesOnly = errors.New("table could only be rebuilt from its recorded changes")

// ChangesOnlyError is the refusal of a full-table reconstruct for a table
// with no snapshot at or before At, when FullTableConfig.AllowChangesOnly is
// off. Its text names no table, no flag and no parameter: the run puts
// "schema.table: " in front of every table's failure, and each surface has
// its own way to opt in (or none) and adds that.
type ChangesOnlyError struct {
	Schema, Table string
	At            time.Time
	// CreateRecordedAt is when the index recorded the statement that last
	// made the table new at or before At (see recordedCreateTableAt), zero
	// when it cannot say. A table created after the newest snapshot is the
	// one case where the changes can be the whole table, and only if every
	// change since that moment is still recorded. It is a hint for the
	// operator, never proof: the index may have started recording after the
	// table existed under another history.
	CreateRecordedAt time.Time
}

func (e *ChangesOnlyError) Error() string {
	return fmt.Sprintf("there is no snapshot at or before %s to start it from. "+
		"Its recorded changes alone give only the rows they touched, with every other row missing, "+
		"so nothing was written for it",
		e.At.UTC().Format(time.RFC3339))
}

func (e *ChangesOnlyError) Unwrap() error { return ErrChangesOnly }

// SplitChangesOnly separates what a run's joined error holds: the tables
// refused with a ChangesOnlyError, and every other error, each in the order
// the run joined them. A caller that gives such a table its own verdict
// (drill, the console's .sql build, the command's advice) reads the first and
// must not lose the second.
func SplitChangesOnly(err error) (refused []*ChangesOnlyError, rest []error) {
	if err == nil {
		return nil, nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range j.Unwrap() {
			r, o := SplitChangesOnly(e)
			refused, rest = append(refused, r...), append(rest, o...)
		}
		return refused, rest
	}
	var e *ChangesOnlyError
	if errors.As(err, &e) {
		return []*ChangesOnlyError{e}, nil
	}
	return nil, []error{err}
}

// createLookback is how many of a table's newest schema_changes rows
// recordedCreateTableAt reads before it gives up.
const createLookback = 50

// recordedCreateTableAt is when the index recorded the statement after which
// the table was new, at or before at. Zero when it cannot say, which is
// every case but one: walking the table's recorded statements from the
// newest, the first that is not a plain ALTER TABLE is a CREATE TABLE or
// CREATE OR REPLACE TABLE without IF NOT EXISTS.
//
// What makes it zero, and why:
//   - CREATE TABLE IF NOT EXISTS: the server logs it whether or not the table
//     was there, so an application that runs it at every start records one
//     per start for a table that may be years old.
//   - a RENAME, DROP or TRUNCATE newer than the CREATE: after a rename into
//     this name (an online schema change's swap) the rows were written under
//     the other name, and the recorded changes of this one do not hold them.
//   - an ALTER TABLE that moves rows without row events (EXCHANGE PARTITION
//     and the like), or one whose text cannot be read.
//   - a statement whose text is not on the row, was cut, or does not read as
//     one of these shapes.
//   - a failed lookup: it only adds a sentence to a refusal.
func recordedCreateTableAt(ctx context.Context, db *sql.DB, schema, table string, at time.Time) time.Time {
	if db == nil {
		return time.Time{}
	}
	rows, err := db.QueryContext(ctx, `
		SELECT ddl_type, ddl_query, detected_at FROM schema_changes
		WHERE schema_name = ? AND table_name = ? AND detected_at <= ?
		ORDER BY detected_at DESC, id DESC
		LIMIT ?`,
		schema, table, at, createLookback)
	if err != nil {
		return time.Time{}
	}
	defer rows.Close()
	for rows.Next() {
		var (
			kind     string
			text     sql.NullString
			detected sql.NullTime
		)
		if err := rows.Scan(&kind, &text, &detected); err != nil {
			return time.Time{}
		}
		if created, decided := createdByStatement(kind, text.String); decided {
			if !created || !detected.Valid {
				return time.Time{}
			}
			return detected.Time.UTC()
		}
	}
	return time.Time{}
}

// createdByStatement reads one recorded statement of a table, newest first.
// decided is false for a statement that leaves the question to the one before
// it: an ALTER TABLE that changes no rows. Otherwise created says whether the
// table was new after it.
func createdByStatement(kind, text string) (created, decided bool) {
	// An inferred PostgreSQL row (#2441) is prose, never a statement.
	if strings.HasPrefix(text, event.InferredDDLPrefix) {
		return false, true
	}
	switch event.DDLKind(kind) {
	case event.DDLAlterTable:
		if strings.TrimSpace(text) == "" {
			return false, true
		}
		if op, _ := ddltext.RowsChangedWithoutEvents(text); op != "" {
			return false, true
		}
		return false, false
	case event.DDLCreateTable, event.DDLReplaceTable:
		return ddltext.CreatesNewTable(text), true
	}
	return false, true
}

// changesOnlyMarker opens the schema file of a table written from its
// recorded changes alone. The schema file is the one file of the table a
// loader always reads first, and this is its first line. `bintrail baseline`
// reads it too, as its second check after the folder's marker file.
func changesOnlyMarker(schema, table string) string {
	schema, table = recovery.SanitizeForComment(schema), recovery.SanitizeForComment(table)
	return fmt.Sprintf(
		baseline.ChangesOnlySchemaPrefix+" The data file(s) of %s.%s hold only the rows its recorded\n"+
			"-- changes touched. A row that no recorded change touched is missing. This is not\n"+
			"-- the whole table unless every row of it was written inside the recorded changes.\n",
		schema, table)
}

// reconstructBinlogOnly is the ErrNoBaseline fallback for full-table
// reconstruct (#766), reached only with FullTableConfig.AllowChangesOnly. A table created after the last baseline snapshot has no
// Parquet to merge against; previously ReconstructTable stopped there and
// returned an empty report, silently discarding every row that only ever
// existed in the binlog — even a table with thousands of rows. This mirrors
// the shim's binlog-only degrade (internal/shim/snapshot.go
// runSnapshotFullTable falling back to runFullTable): fetch every event for
// the table up to cfg.At and emit the latest surviving row per PK, skipping
// DELETEs. Unlike the shim's degrade, it refuses a window holding a TRUNCATE,
// DROP, RENAME or CREATE OR REPLACE on the table (#1674); the shim's
// binlog-only paths do not check that yet. There is no baseline Parquet to read a CREATE TABLE statement
// from, and fabricating one from schema_snapshots column metadata risks
// silently shipping a wrong PK/engine/charset/index definition as fact — so
// the schema file records why it's missing instead, and the caller must
// supply the table structure before loading the accompanying data file(s).
func reconstructBinlogOnly(
	ctx context.Context,
	cfg FullTableConfig,
	schema, table string,
	db *sql.DB,
	engine *query.Engine,
	resolver *metadata.Resolver,
	dbName string,
	rep *TableReport,
	start time.Time,
) (*TableReport, error) {
	tm, err := resolver.Resolve(schema, table)
	if err != nil {
		return nil, fmt.Errorf("resolve schema for %s.%s: %w", schema, table, err)
	}
	pkCols := tm.PKColumnMetas()
	if len(pkCols) == 0 {
		return nil, fmt.Errorf("%s.%s has no primary key in the loaded snapshot; full-table reconstruct requires a PK", schema, table)
	}
	// Same generated-PK gate as the baseline path (#1266), and this path is
	// MORE exposed, not less: with no baseline probe to fail loudly, a
	// versioned table's history-row inserts fold under their own full
	// pk_values and would be emitted as duplicate live rows (the output
	// column list excludes generated columns, so nothing distinguishes them).
	// Unlike the baseline path it cannot read a versioned table (#2007): the
	// decision needs a snapshot's CREATE TABLE, and there is none here.
	if pkCol, ok := GeneratedPKColumn(pkCols); ok {
		return nil, fullTableGeneratedPKRefusal(schema, table, pkCol)
	}

	// Generated columns can't be set explicitly in an INSERT, so exclude them
	// from the emitted schema — same exclusion `bintrail baseline` applies.
	colNames := make([]string, 0, len(tm.Columns))
	for _, c := range tm.Columns {
		if c.IsGenerated {
			continue
		}
		colNames = append(colNames, c.Name)
	}
	if len(colNames) == 0 {
		return nil, fmt.Errorf("%s.%s has no non-generated columns in the loaded snapshot", schema, table)
	}

	fetcher := cfg.ArchiveFetcher
	if fetcher == nil {
		fetcher = parquetquery.Fetch
	}
	// Streamed and folded page by page, same as the baseline path (#1097):
	// this fallback has no baseline to bound the window, so it is if anything
	// the more exposed of the two — it fetches the WHOLE retained binlog
	// history for the table.
	fold, err := foldWindow(ctx, withFoldBudgets(cfg, foldConfig{
		DB:       db,
		Engine:   engine,
		DBName:   dbName,
		Resolver: resolver,
		Schema:   schema,
		Table:    table,
		PKCols:   pkCols,
		Opts: query.Options{
			Schema: schema,
			Table:  table,
			Until:  &cfg.At,
			// No Since — there is no baseline instant to anchor from; fetch
			// the whole retained binlog-only window up to cfg.At.
		},
		AllowGaps:      cfg.AllowGaps,
		ArchiveFetcher: fetcher,
	}))
	if err != nil {
		return nil, err
	}
	rep.EventsApplied = fold.Total
	rep.FetchDuration, rep.FoldDuration = fold.FetchDuration, fold.FoldDuration
	changes := fold.Changes

	// Refuse a TRUNCATE/DROP/RENAME/CREATE OR REPLACE inside the window this
	// fallback read (#1674), as the baseline path does at step 3b. Such a
	// statement emits no row events, and the changes folded here still hold
	// the rows it removed, so the output would bring them back as if they
	// existed at cfg.At. The window has no fixed lower bound: it starts at the
	// oldest change still retained, fold.First. A statement older than that
	// cannot bring anything back, so it is no reason to refuse. The bound is
	// one second earlier because both clocks are whole seconds and a statement
	// in the same second may follow that change: refusing there is the
	// recoverable mistake, a resurrected row is not.
	//
	// By time alone, with no anchor (#1912 places a statement by position
	// against a snapshot's anchor). There is no snapshot here that a statement
	// could have been indexed after: the window is whatever the index holds
	// now, read by this same run, and its changes are fetched by time.
	if fold.First != nil {
		w := DDLWindow{Since: fold.First.EventTimestamp.Add(-time.Second), Until: cfg.At}
		f, err := findDestructiveDDL(ctx, db, schema, table, w)
		ddlType, detectedAt, found := f.first.Type, f.first.DetectedAt, f.how != ddlOutside
		switch {
		case errors.Is(err, errSchemaChangesMissing):
			// An index too old to record DDL. The baseline paths treat this
			// as nothing to check, because a baseline still anchors their
			// merge; here it is the ONLY thing standing between a TRUNCATE
			// and rows coming back, so it is said out loud rather than
			// skipped in silence.
			slog.Warn("reconstruct: this index does not record DDL, so a TRUNCATE, DROP or RENAME inside the rebuilt window could not be checked for; rows such a statement removed may appear in the output as if they still existed",
				"schema", schema, "table", table,
				"action", "re-run after `bintrail snapshot` has recorded schema changes, or rebuild from a baseline taken after the statement")
		case err != nil:
			return nil, err
		case found:
			return nil, binlogOnlyDestructiveDDLErr(schema, table, ddlType, detectedAt, fold.First.EventTimestamp)
		}
		// An ALTER in the same window that narrowed a column's character set
		// wrote '?' for what the new set cannot hold, with no row event
		// (#2750): refuse when a row this writes carries a value its last
		// change wrote before that ALTER and the new set cannot hold. Checked
		// before anything is written, so a refusal leaves no output behind.
		// An index with no schema_changes table finds nothing here, and was
		// warned about just above. Its window is the changes written, placed
		// by position as well as time (ChangesWindow): an ALTER that waited
		// on a lock carries a time from before the changes it follows.
		held := make([]*query.ResultRow, 0, len(changes))
		for _, ev := range changes {
			held = append(held, ev)
		}
		nw, _ := ChangesWindow(held, cfg.At)
		narrowings, err := FindCharsetNarrowings(ctx, db, schema, table, nw)
		if err != nil {
			return nil, err
		}
		for _, note := range narrowings.Notes() {
			slog.Warn("reconstruct: "+note, "schema", schema, "table", table)
		}
		if err := checkChangesNarrowing(narrowings, changes); err != nil {
			return nil, err
		}
	}

	// A table that only ever existed after the last baseline was very likely
	// CREATEd during the retained binlog window, and the schema-drift guard
	// (#700) records every CREATE TABLE's exact DDL text in schema_changes.
	// Prefer that real, captured statement over a fabricated one; only fall
	// back to the explanatory placeholder when no such record exists (e.g.
	// the table predates schema_changes, or genuinely was never baselined
	// for another reason).
	captured, err := findCapturedCreate(ctx, db, schema, table, cfg.At)
	if err != nil {
		slog.Warn("could not query schema_changes for a captured CREATE TABLE; using placeholder schema file",
			"schema", schema, "table", table, "error", err)
	}
	// The definition is written the way mydumper writes one (#3545), or not
	// at all: a loader that cannot read it as a CREATE TABLE loads the rows
	// into whatever table of that name is there.
	if captured.Found {
		if stmt, ok := schemaFileCreate(captured.DDL, table); ok {
			captured.DDL = stmt
		} else {
			captured = capturedCreate{Unrewritable: notLoadableCreateForm}
		}
	}
	createSQL, ddlFound := captured.DDL, captured.Found
	switch {
	case captured.FromIfNotExists:
		createSQL = changesOnlyMarker(schema, table) + ifNotExistsHeader + mydumperSchemaPreamble + createSQL
	case ddlFound:
		// The captured DDL is from CREATE time; it does not reflect any ALTER
		// applied later, up to cfg.At (that class of point-in-time schema
		// drift is the separately-tracked #600/#601/#602 family). Label it so
		// a reader doesn't mistake it for a verified-current definition.
		createSQL = changesOnlyMarker(schema, table) +
			"-- bintrail: CREATE TABLE captured from schema_changes at table-creation time\n" +
			"-- (binlog-only fallback, #766). If the table was ALTERed afterwards, this may\n" +
			"-- not match the columns in the accompanying data file(s) — verify before loading.\n" +
			mydumperSchemaPreamble + createSQL
	case captured.Unrewritable != "":
		slog.Warn("the newest CREATE TABLE recorded for the table could not be written as a plain CREATE TABLE without a database name; "+
			"the schema file holds no definition",
			"schema", schema, "table", table, "statement", captured.Unrewritable)
		createSQL = binlogOnlySchemaPlaceholderUnrewritable(schema, table, captured.Unrewritable)
	default:
		createSQL = binlogOnlySchemaPlaceholder(schema, table)
	}

	rep.BinlogOnly = true
	// Listed before its first file exists, so that a run killed in between
	// leaves a folder that lists the table rather than one that hides it.
	if err := baseline.AppendChangesOnlyTable(cfg.OutputDir, schema, table); err != nil {
		return nil, err
	}
	if err := writeBinlogOnlyChanges(cfg.OutputDir, schema, table, pkCols, tm.Columns, colNames, cfg.ChunkSize, cfg.SpaceCheck, createSQL, changes, rep); err != nil {
		return nil, err
	}
	rep.Duration = time.Since(start)

	slog.Warn("full-table reconstruct: table written from its recorded changes only; "+
		"a row that no recorded change touched is not in the output",
		"schema", schema, "table", table,
		"events_applied", rep.EventsApplied,
		"inserts_emitted", rep.InsertsEmitted,
		"deletes_skipped", rep.DeletesSkipped)

	return rep, nil
}

// binlogOnlyDestructiveDDLErr is the #1674 refusal. It wraps ErrDestructiveDDL
// like the baseline path's, so a caller that grades by sentinel (refused-ddl)
// reads it the same way, but it names this path's own situation: there is no
// backup, and the recorded changes still hold the removed rows.
func binlogOnlyDestructiveDDLErr(schema, table, ddlType string, detectedAt, firstChange time.Time) error {
	effect := "the rows it removed would come back in the output as if they still existed"
	if changesRowsWithoutEvents(ddlType) {
		effect = "the output would not match the table after it"
	}
	return fmt.Errorf(
		"%w: %s.%s has no backup, so it would be rebuilt from its recorded changes alone, starting at %s. "+
			"A %s at %s lies inside those changes, and it wrote no row changes of its own, so %s. "+
			"Rebuild the table to a moment before %s, "+
			"or take a backup of it: a backup taken after the %s lets a later moment be rebuilt from that backup",
		ErrDestructiveDDL, schema, table, firstChange.UTC().Format(time.RFC3339),
		ddlType, detectedAt.UTC().Format(time.RFC3339), effect, detectedAt.UTC().Format(time.RFC3339), ddlType)
}

// binlogOnlySchemaPlaceholder is the schema-file text used when no captured
// CREATE TABLE DDL is available: fabricating one from column metadata risks
// silently shipping a wrong PK/engine/charset/index definition as fact.
//
// The whole return value is a "--" comment block, so the names are sanitized
// (#1120): a line break in either would end the comment and leave the remainder
// of the identifier executing as SQL. That matters despite the body telling the
// operator to create the table themselves — this text occupies the
// <db>.<table>-schema.sql slot that myloader applies, so ANY non-comment line in
// it runs.
//
// There is no executable sibling here carrying the exact bytes: the comment is
// the whole artifact, and the operator's task is precisely to read the name off
// it. That is why SanitizeForComment renders losslessly rather than flattening —
// the name a break-bearing table shows up under stays recoverable from the text,
// instead of silently becoming a different, plausible-looking one.
func binlogOnlySchemaPlaceholder(schema, table string) string {
	marker := changesOnlyMarker(schema, table)
	schema, table = recovery.SanitizeForComment(schema), recovery.SanitizeForComment(table)
	return marker + fmt.Sprintf(
		"-- bintrail: no baseline snapshot exists for %s.%s (table created after the last\n"+
			"-- `bintrail baseline` run, or never baselined), and no CREATE TABLE statement for\n"+
			"-- it was found in schema_changes either. The rows in the accompanying data\n"+
			"-- file(s) were recovered entirely from the binlog (binlog-only fallback, #766);\n"+
			"-- the table structure is deliberately NOT fabricated here. Create the table\n"+
			"-- structure yourself before loading the data file(s), and load them with the mysql\n"+
			"-- client: the folder's metadata file is _METADATA, so myloader refuses it.\n",
		schema, table)
}

// ifNotExistsHeader labels a schema file whose definition is a recorded
// CREATE TABLE IF NOT EXISTS written without the clause.
const ifNotExistsHeader = "-- bintrail: the newest CREATE TABLE recorded in schema_changes for this table was\n" +
	"-- a CREATE TABLE IF NOT EXISTS, written here without the clause (binlog-only\n" +
	"-- fallback, #766). An application may run that statement at every start, so at\n" +
	"-- the source it may have created nothing: the table can have been defined by an\n" +
	"-- earlier statement or altered since. Verify it against the data file(s) before loading.\n"

// binlogOnlySchemaPlaceholderUnrewritable is the placeholder for a table whose
// newest recorded CREATE TABLE is a form that cannot be written as it is
// (stmt: CREATE OR REPLACE TABLE, CREATE TABLE IF NOT EXISTS) and could not be
// rewritten. Unlike binlogOnlySchemaPlaceholder it does not say that nothing
// was recorded: the statement is in schema_changes, where the operator can
// read it.
func binlogOnlySchemaPlaceholderUnrewritable(schema, table, stmt string) string {
	marker := changesOnlyMarker(schema, table)
	schema, table = recovery.SanitizeForComment(schema), recovery.SanitizeForComment(table)
	why := ""
	switch stmt {
	case qualifiedCreateForm:
		why = "-- statement recorded for it in schema_changes names its database, and that\n" +
			"-- part of the name could not be taken out. As written it would create the\n" +
			"-- table in that database whatever database this file is loaded into, so it is\n"
	case crossDatabaseReferenceForm:
		why = "-- statement recorded for it in schema_changes has a foreign key to a table of\n" +
			"-- another database (or one whose name could not be read). Loaded anywhere, it\n" +
			"-- would tie the new table to that live table, which could then not delete or\n" +
			"-- change a referenced row while the new table exists, so it is\n"
	case notLoadableCreateForm:
		why = "-- statement recorded for it in schema_changes is one a loader cannot read as a\n" +
			"-- table definition (CREATE TABLE ... LIKE, or ... AS SELECT with no column\n" +
			"-- list), so it is\n"
	}
	if why != "" {
		return marker + fmt.Sprintf(
			"-- bintrail: no baseline snapshot exists for %s.%s. The newest CREATE TABLE\n"+
				why+
				"-- not used here. The rows in the accompanying data file(s) were recovered\n"+
				"-- entirely from the binlog (binlog-only fallback, #766). Create the table\n"+
				"-- structure yourself before loading them, and load them with the mysql\n"+
				"-- client: the folder's metadata file is _METADATA, so myloader refuses it.\n",
			schema, table)
	}
	return marker + fmt.Sprintf(
		"-- bintrail: no baseline snapshot exists for %s.%s. The newest CREATE TABLE\n"+
			"-- statement recorded for it in schema_changes is a %s that could\n"+
			"-- not be rewritten as a plain CREATE TABLE, and as written it could drop or fill\n"+
			"-- a table already on the target, so it is not used here. The rows in the\n"+
			"-- accompanying data file(s) were recovered entirely from the binlog (binlog-only\n"+
			"-- fallback, #766). Create the table structure yourself before loading them, and\n"+
			"-- load them with the mysql client: the folder's metadata file is _METADATA, so\n"+
			"-- myloader refuses it.\n",
		schema, table, stmt)
}

// findCapturedCreateTableDDL looks up the most recent CREATE TABLE statement
// (a CREATE OR REPLACE TABLE counts, rewritten to a plain CREATE TABLE so that
// loading the schema file cannot drop a table that already exists, and so does
// a CREATE TABLE IF NOT EXISTS, rewritten the same way so that loading it
// cannot put the rows into a table that already exists)
// the schema-drift guard (#700) recorded for schema.table at-or-before at, in
// schema_changes.ddl_query. found is false (with a nil error) when no such
// row exists — the caller falls back to binlogOnlySchemaPlaceholder.
func findCapturedCreateTableDDL(ctx context.Context, db *sql.DB, schema, table string, at time.Time) (ddl string, found bool, err error) {
	c, err := findCapturedCreate(ctx, db, schema, table, at)
	return c.DDL, c.Found, err
}

// capturedCreate is what findCapturedCreate read for a table.
type capturedCreate struct {
	// DDL is the statement to write as the table's definition, Found whether
	// there is one.
	DDL   string
	Found bool
	// FromIfNotExists: DDL is a CREATE TABLE IF NOT EXISTS written without
	// the clause. At the source such a statement may have created nothing.
	FromIfNotExists bool
	// Unrewritable names the form of the newest recorded statement when it
	// was one that cannot be written as it is (CREATE OR REPLACE TABLE,
	// CREATE TABLE IF NOT EXISTS) and the rewrite could not read it. Found is
	// false then: the caller writes the placeholder, and must not say that
	// nothing was recorded.
	Unrewritable string
}

// qualifiedCreateForm is capturedCreate.Unrewritable for a recorded CREATE
// TABLE whose name has a database part that could not be taken out.
const qualifiedCreateForm = "CREATE TABLE naming its database"

// findCapturedCreate is findCapturedCreateTableDDL with what the caller needs
// to label the schema file truthfully.
//
// The definition it returns never names a database (#3545): the schema file
// is loaded into the database the loader selects, and a recorded CREATE TABLE
// shop.t would create the table in shop, the live database, whatever database
// it was loaded into. The database part comes out after the IF NOT EXISTS and
// OR REPLACE rewrites, so a statement with both gets both; one whose database
// part cannot be taken out gets the placeholder.
func findCapturedCreate(ctx context.Context, db *sql.DB, schema, table string, at time.Time) (capturedCreate, error) {
	c, err := findCapturedCreateAsLogged(ctx, db, schema, table, at)
	if err != nil || !c.Found {
		return c, err
	}
	ddl, ok := ddltext.WithoutSchemaQualifier(c.DDL)
	if !ok {
		return capturedCreate{Unrewritable: qualifiedCreateForm}, nil
	}
	// A foreign key to the table's own database loses the database part too:
	// as written it would tie the copy to the live parent table, which then
	// refuses to delete or change a referenced row while the copy exists. One
	// to another database cannot be pointed anywhere else, so the statement
	// is not used.
	ddl, ok = ddltext.WithoutSameSchemaReferences(ddl, schema)
	if !ok {
		return capturedCreate{Unrewritable: crossDatabaseReferenceForm}, nil
	}
	c.DDL = ddl
	return c, nil
}

// crossDatabaseReferenceForm is capturedCreate.Unrewritable for a recorded
// CREATE TABLE with a foreign key to a table of another database (or one
// whose name could not be read).
const crossDatabaseReferenceForm = "CREATE TABLE with a foreign key to another database"

// notLoadableCreateForm is capturedCreate.Unrewritable for a recorded CREATE
// TABLE a loader cannot read as a table definition: CREATE TABLE ... LIKE,
// CREATE TABLE ... AS SELECT with no column list, or one with a line that
// ends in ";" inside it.
const notLoadableCreateForm = "CREATE TABLE a loader cannot read as a table definition"

// mydumperSchemaPreamble goes between the bintrail comments of a changes-only
// schema file and its CREATE TABLE, as in a mydumper schema file. myloader
// reads a schema file as statements that each end at a line ending in ";",
// and takes one as the table's CREATE TABLE only when it STARTS with
// "CREATE TABLE " (#3545): the comments have to end inside a statement of
// their own. The foreign key checks are off for the CREATE, so a foreign key
// to a table that is not loaded yet does not stop it, as in mydumper's file.
const mydumperSchemaPreamble = "/*!40101 SET NAMES utf8mb4*/;\n/*!40014 SET FOREIGN_KEY_CHECKS=0*/;\n"

// schemaFileCreate writes a recorded CREATE TABLE the way a mydumper schema
// file holds one: CREATE TABLE `name` (...);\n, the name in backticks and
// the statement ending in ";" at the end of its line. myloader reads the
// table's name only between backticks, and with -o drops the table of that
// name before creating it; read wrong, it loads the rows into the table that
// is there instead (#3545). ok is false for a statement it cannot write so.
func schemaFileCreate(ddl, table string) (string, bool) {
	name, rest, ok := ddltext.SplitCreateTable(ddl)
	if !ok || name != table {
		return "", false
	}
	rest = strings.TrimRight(rest, " \t\r\n")
	rest = strings.TrimRight(strings.TrimSuffix(rest, ";"), " \t\r\n")
	// myloader needs "(" after the name (it refuses CREATE TABLE ... LIKE
	// and an AS SELECT with no column list), and ends a statement at any
	// line that ends in ";".
	if !strings.HasPrefix(strings.TrimLeft(rest, " \t\r\n"), "(") ||
		strings.Contains(rest, ";\n") || strings.Contains(rest, ";\r\n") {
		return "", false
	}
	end := ";\n"
	// A comment after the closing parenthesis would swallow a ";" on its
	// line, so the ";" gets a line of its own there.
	if tail := rest[strings.LastIndexByte(rest, ')')+1:]; strings.Contains(tail, "--") ||
		strings.Contains(tail, "#") || strings.Contains(tail, "/*") {
		end = "\n;\n"
	}
	return "CREATE TABLE " + recovery.QuoteName(table) + rest + end, true
}

// findCapturedCreateAsLogged is findCapturedCreate before the database part
// of the name is taken out.
func findCapturedCreateAsLogged(ctx context.Context, db *sql.DB, schema, table string, at time.Time) (capturedCreate, error) {
	row := db.QueryRowContext(ctx, `
		SELECT ddl_type, ddl_query FROM schema_changes
		WHERE schema_name = ? AND table_name = ? AND ddl_type IN (?, ?) AND detected_at <= ?
		  AND ddl_query NOT LIKE ?
		ORDER BY detected_at DESC, id DESC
		LIMIT 1`,
		// An inferred PostgreSQL CREATE (#2441) is prose, not a statement.
		schema, table, event.DDLCreateTable, event.DDLReplaceTable, at, event.InferredDDLPrefix+"%")
	var kind, ddl string
	if err := row.Scan(&kind, &ddl); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return capturedCreate{}, nil
		}
		return capturedCreate{}, err
	}
	if kind == string(event.DDLCreateTable) {
		// A CREATE TABLE IF NOT EXISTS (an application that runs it at every
		// start records one per start) is written as the plain CREATE TABLE.
		// With the clause, a loader whose target already has the table loads
		// the rows into it instead of stopping at "table exists". A clause
		// the rewrite cannot take out gets the placeholder.
		if plain, ok := ddltext.WithoutIfNotExists(ddl); ok {
			return capturedCreate{DDL: plain, Found: true, FromIfNotExists: true}, nil
		}
		if ddltext.HasIfNotExists(ddl) {
			return capturedCreate{Unrewritable: "CREATE TABLE IF NOT EXISTS"}, nil
		}
		return capturedCreate{DDL: ddl, Found: true}, nil
	}
	// CREATE OR REPLACE TABLE. The fallback writes this statement as the
	// schema file myloader runs. As logged, on MariaDB it would drop a table
	// that already exists on the target, rows included; as a plain CREATE
	// TABLE it defines the same table and stops at "table exists". A shape the
	// rewrite cannot read gets the placeholder rather than a statement that
	// can drop a table.
	loc := replaceTableHeadRe.FindStringSubmatchIndex(ddl)
	if loc == nil {
		return capturedCreate{Unrewritable: "CREATE OR REPLACE TABLE"}, nil
	}
	return capturedCreate{DDL: ddl[:loc[3]] + "CREATE TABLE" + ddl[loc[1]:], Found: true}, nil
}

// replaceTableHeadRe matches MariaDB's CREATE OR REPLACE TABLE at the start of a
// captured statement, past any leading comments. Group 1 is the comments.
var replaceTableHeadRe = regexp.MustCompile(`(?is)^((?:\s+|/\*.*?\*/|--[^\n]*(?:\n|$)|#[^\n]*(?:\n|$))*)CREATE\s+OR\s+REPLACE\s+TABLE\b`)

// writeBinlogOnlyChanges writes the reconstructBinlogOnly output: a schema
// file (createSQL — either a real captured CREATE TABLE or the explanatory
// placeholder, decided by the caller) and one data row per surviving entry in
// changes, in deterministic PK order. Updates rep.InsertsEmitted/
// DeletesSkipped/Files in place. Split out from reconstructBinlogOnly so it's
// unit-testable without a MySQL index connection (it does no IO beyond
// outputDir).
func writeBinlogOnlyChanges(
	outputDir, schema, table string,
	pkCols []metadata.ColumnMeta,
	columns []metadata.ColumnMeta,
	colNames []string,
	chunkSize int64,
	spaceCheck func(dir string, need int64) error,
	createSQL string,
	changes map[string]*query.ResultRow,
	rep *TableReport,
) (retErr error) {
	// The #592 (unresolved-TOAST) guard and the #782 (PK-changing UPDATE)
	// split are NOT here: like the baseline path, this one now streams its
	// window through foldEventWindow, which runs both per event on the
	// untrimmed event before folding it (a moved row reaches this function as
	// a dead old key and a live new key, #2501). Re-adding a before-image
	// check against `changes` would be a
	// no-op that reads as a guard — retainEvent has blanked RowBefore by the
	// time the map reaches this function. See the note above
	// mergeBaselineIntoWriter.
	mw, err := NewMydumperWriter(outputDir, schema, table, colNames, chunkSize)
	if err != nil {
		return fmt.Errorf("open mydumper writer: %w", err)
	}
	mw.spaceCheck = spaceCheck
	// The CREATE shipped here is the one captured at table creation, while the
	// writer formats by the newest schema snapshot: an ALTER between them
	// (CHAR(36) to UUID) must refuse, as on the baseline path.
	if err := checkMariaDBFixedTypesAgree(createSQL, columns, schema, table); err != nil {
		return err
	}
	mw.SetColumnTypes(columns)
	// Same #1162 error-path discard as mergeBaselineIntoWriter: this path has
	// no pre-writer guards at all, so any mid-write failure would otherwise
	// finalize a loadable, silently-truncated chunk plus the schema file.
	defer func() {
		if retErr == nil {
			return
		}
		if derr := mw.Discard(); derr != nil {
			slog.Warn("could not remove partial mydumper output for failed table",
				"schema", schema, "table", table, "error", derr)
		}
	}()

	if err := mw.WriteSchema(createSQL); err != nil {
		return err
	}

	// Deterministic order: sort by PK string so tests can assert on output
	// without flakiness (mirrors the "new PKs" tail loop in mergeBaselineImages).
	pks := make([]string, 0, len(changes))
	for pk := range changes {
		pks = append(pks, pk)
	}
	sort.Strings(pks)
	for _, pk := range pks {
		ev := changes[pk]
		if ev.EventType == event.EventDelete {
			rep.DeletesSkipped++
			continue
		}
		if ev.RowAfter == nil {
			slog.Error("event has nil RowAfter; skipping to avoid emitting all-NULL tuple",
				"schema", schema, "table", table, "pk", pk,
				"event_type", ev.EventType, "event_id", ev.EventID)
			continue
		}
		if err := mw.WriteRow(rowAfterOrdered(ev.RowAfter, colNames, schema, table)); err != nil {
			return err
		}
		rep.InsertsEmitted++
	}

	if err := mw.Close(); err != nil {
		return fmt.Errorf("close mydumper writer: %w", err)
	}
	rep.Files = mw.Files()
	rep.RowsWritten = mw.Rows()
	return nil
}

// splitSchemaTable parses "db.table" into (db, table, true), splitting at
// the first dot: a table name may hold a dot (`order.items`, #2006), and a
// schema name with one is refused when a snapshot is made, so the first dot
// is always the separator. Rejects an entry with no dot or an empty half.
func splitSchemaTable(entry string) (string, string, bool) {
	parts := strings.SplitN(entry, ".", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	if parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// materializeBaselineLocal ensures the baseline Parquet is available on the
// local filesystem. Local paths are returned as-is with a no-op cleanup. S3
// URLs are downloaded to a temp file via DuckDB's httpfs + COPY so DuckDB
// can then query the resulting local file without an outbound connection.
// tuning sets the DuckDB session's resource budget for that download (#842);
// effectiveDuckDBTuning normalizes a zero-value Tuning to the container-safe
// default, so passing duckdbutil.Tuning{} (any caller that hasn't been wired
// with an explicit budget — e.g. the shim, verify) is always safe.
func materializeBaselineLocal(ctx context.Context, path string, tuning duckdbutil.Tuning) (string, func(), error) {
	return materializeBaselineLocalIn(ctx, path, tuning, "", nil)
}

// materializeBaselineLocalIn is materializeBaselineLocal downloading under dir
// (FullTableConfig.DownloadDir); "" is the system temporary directory. With a
// dir and a spaceCheck, the free disk there is checked against the object's
// size before anything is downloaded.
func materializeBaselineLocalIn(ctx context.Context, path string, tuning duckdbutil.Tuning, dir string, spaceCheck func(string, int64) error) (string, func(), error) {
	if !strings.HasPrefix(path, "s3://") {
		// At-rest integrity (#636): validate the local file against its snapshot's
		// _MANIFEST before any reader trusts it (DuckDB validates nothing). Fail
		// loud on corruption; a legacy snapshot with no manifest is a no-op.
		if err := baselineintegrity.ValidateLocalFileOnce(path); err != nil {
			return "", nil, err
		}
		return path, func() {}, nil
	}
	// At-rest integrity (#636/#698): validate the ORIGINAL S3 object bytes
	// against the snapshot's _MANIFEST before the DuckDB COPY below re-encodes
	// them — the temp copy is no longer byte-identical to the object, so this
	// pre-pass is the only point where the manifest's raw-byte CRC applies.
	if err := validateS3Baseline(ctx, path); err != nil {
		return "", nil, err
	}
	if dir != "" && spaceCheck != nil {
		// Before the download, on the disk it lands on (#2212): a staging disk
		// that cannot hold the file is a refusal here, not a failure half way
		// through DuckDB's COPY. A size that cannot be read is checked as zero
		// (the check's own margin still applies) and said, never skipped quietly.
		need, err := s3ObjectSize(ctx, path)
		if err != nil {
			slog.Warn("could not read the size of the previous snapshot from its bucket before downloading it; checking only the free-space margin",
				"path", path, "error", err)
			need = 0
		}
		if err := spaceCheck(dir, need); err != nil {
			return "", nil, err
		}
	}
	// Download via DuckDB httpfs. Keep the temp file around until cleanup().
	tmpDir, err := baselineDownloadDir(dir)
	if err != nil {
		return "", nil, err
	}
	tmpPath := filepath.Join(tmpDir, "baseline.parquet")
	if err := downloadS3Baseline(ctx, tuning, path, tmpPath); err != nil {
		os.RemoveAll(tmpDir)
		return "", nil, localWriteErr(err)
	}
	cleanup := func() { os.RemoveAll(tmpDir) }
	return tmpPath, cleanup, nil
}

// validateS3Baseline and s3ObjectSize are the two S3 reads before a download,
// indirected so a test can drive the disk check without a bucket.
var (
	validateS3Baseline = baselineintegrity.ValidateS3File
	s3ObjectSize       = func(ctx context.Context, s3URL string) (int64, error) {
		bucket, key, err := storage.ParseS3URL(s3URL)
		if err != nil {
			return 0, err
		}
		b, err := sizeBackendFor(ctx, bucket)
		if err != nil {
			return 0, fmt.Errorf("open bucket s3://%s: %w", bucket, err)
		}
		n, err := b.Size(ctx, key)
		if err != nil {
			// Dropped, so the next table builds a fresh client: an expired
			// credential or a wrong region would otherwise fail every table.
			dropSizeBackend(bucket, b)
			return 0, fmt.Errorf("size s3://%s/%s: %w", bucket, key, err)
		}
		return n, nil
	}
)

// objectSizer is what s3ObjectSize needs of a bucket client.
type objectSizer interface {
	Size(ctx context.Context, key string) (int64, error)
}

// newSizeBackend opens a bucket for sizing, reporting whether its region is
// the us-east-1 fallback (storage.NewS3BackendUnprobedRegion). Indirected for
// tests.
var newSizeBackend = func(ctx context.Context, bucket string) (objectSizer, bool, error) {
	return storage.NewS3BackendUnprobedRegion(ctx, storage.S3Config{Bucket: bucket})
}

// sizeBackends holds one S3 client per bucket for s3ObjectSize, so a fold of
// many tables does not build a client (and resolve credentials and the
// bucket's region) per table. Never a client whose region was a fallback,
// and a client whose request failed is dropped (dropSizeBackend): either
// would fail every later table until a restart. The client is built outside
// the lock, so concurrent folds do not queue behind one slow region lookup;
// two that race both build one and the first stored wins.
var (
	sizeBackendsMu sync.Mutex
	sizeBackends   = map[string]objectSizer{}
)

func sizeBackendFor(ctx context.Context, bucket string) (objectSizer, error) {
	sizeBackendsMu.Lock()
	b := sizeBackends[bucket]
	sizeBackendsMu.Unlock()
	if b != nil {
		return b, nil
	}
	b, fellBack, err := newSizeBackend(ctx, bucket)
	if err != nil {
		return nil, err
	}
	if fellBack {
		return b, nil // used once, never kept
	}
	sizeBackendsMu.Lock()
	defer sizeBackendsMu.Unlock()
	if kept := sizeBackends[bucket]; kept != nil {
		return kept, nil
	}
	sizeBackends[bucket] = b
	return b, nil
}

// dropSizeBackend forgets b for bucket, if it is still the one kept.
func dropSizeBackend(bucket string, b objectSizer) {
	sizeBackendsMu.Lock()
	defer sizeBackendsMu.Unlock()
	if sizeBackends[bucket] == b {
		delete(sizeBackends, bucket)
	}
}

// resetSizeBackends forgets every kept client; tests call it.
func resetSizeBackends() {
	sizeBackendsMu.Lock()
	sizeBackends = map[string]objectSizer{}
	sizeBackendsMu.Unlock()
}

// downloadS3Baseline copies one s3:// Parquet object to a local file through
// DuckDB's httpfs. Indirected so a test can fail the download without a bucket.
var downloadS3Baseline = func(ctx context.Context, tuning duckdbutil.Tuning, src, dst string) error {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return fmt.Errorf("open duckdb: %w", err)
	}
	defer db.Close()
	applyDuckDBTuning(ctx, db, tuning)
	if err := duckdbutil.LoadHTTPFS(ctx, db); err != nil {
		return fmt.Errorf("load httpfs: %w", err)
	}
	if err := duckdbutil.EnableS3CredentialChainFor(ctx, db, "", src); err != nil {
		return err
	}
	safeSrc := strings.ReplaceAll(duckdbutil.FileGlob(src), "'", "''")
	safeDst := strings.ReplaceAll(dst, "'", "''")
	if _, err := db.ExecContext(ctx, s3DownloadCopySQL(safeSrc, safeDst)); err != nil {
		return fmt.Errorf("download s3 baseline: %w", err)
	}
	return nil
}

// ErrLocalDiskFull marks a write to a LOCAL folder (the download of an s3://
// previous snapshot, or a compaction's temporary merge) that found the disk
// full (#2212). DuckDB reports that as text with no errno to unwrap, so it is
// classified here, where the write is known to be local, and never by
// matching the words later: the index MySQL reports its own full tmp disk with
// the same words, and that failure has nothing to do with this host's disk.
var ErrLocalDiskFull = errors.New("no space left on the local disk")

// localWriteErr wraps err with ErrLocalDiskFull when it says the disk is full;
// any other error is returned unchanged.
func localWriteErr(err error) error {
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "no space left on device") {
		return err
	}
	return fmt.Errorf("%w: %w", ErrLocalDiskFull, err)
}

// baselineDownloadDir makes the temporary folder one s3:// baseline is
// downloaded into: under dir, or the system's temporary directory when dir is
// "". A dir that cannot be used is an error, never a quiet fall back to the
// system temporary directory: the caller chose it so the download lands on
// the disk it measures.
func baselineDownloadDir(dir string) (string, error) {
	tmp, err := os.MkdirTemp(dir, "bintrail-baseline-*")
	if err != nil {
		if dir != "" {
			return "", fmt.Errorf("create a folder to download the previous snapshot into under %s: %w", dir, err)
		}
		return "", fmt.Errorf("mkdir temp: %w", err)
	}
	return tmp, nil
}

// ReadBaselineColumns returns the column names of a baseline Parquet file (local
// or s3://). This is the authoritative non-generated column set for fingerprinting
// the table: mydumper excludes true STORED/VIRTUAL generated columns from the dump
// but keeps ordinary expression-default (DEFAULT_GENERATED) columns, so the Parquet
// schema is exactly the set to hash — deriving it from a schema snapshot's
// is_generated flag instead would wrongly drop DEFAULT_GENERATED columns (the
// trap consistency.ConsistentTableChecksum documents) and silently under-verify them.
//
// tuning sets the DuckDB session's resource budget (#842); zero value falls
// back to the container-safe default (effectiveDuckDBTuning). Callers that
// resolve an operator-supplied --ultrafast/--duckdb-* tuning (verify) should
// pass it through here so it's honored on this path too, not just archive
// fetches.
func ReadBaselineColumns(ctx context.Context, path string, tuning duckdbutil.Tuning) ([]string, error) {
	localPath, cleanup, err := materializeBaselineLocal(ctx, path, tuning)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	return readBaselineColumns(ctx, localPath, tuning)
}

// readBaselineColumns opens the local Parquet file with DuckDB and returns
// the column names in the order parquet_scan() emits them. This order is
// the canonical column order for the emitted INSERT statements. tuning sets
// the session's resource budget (#842); see effectiveDuckDBTuning.
func readBaselineColumns(ctx context.Context, localPath string, tuning duckdbutil.Tuning) ([]string, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	defer db.Close()
	applyDuckDBTuning(ctx, db, tuning)

	safePath := strings.ReplaceAll(duckdbutil.FileGlob(localPath), "'", "''")
	q := fmt.Sprintf("SELECT * FROM parquet_scan('%s') LIMIT 0", safePath)
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("describe baseline: %w", err)
	}
	defer rows.Close()
	return rows.Columns()
}

// zipMap pairs cols with vals to produce a map[string]any view of a row.
// In mergeBaselineImages the result is used both for PK canonicalization and,
// for a pass-through baseline row, as the emitted row itself — so the map is
// retained downstream (see the retention-safety note in that loop). It must
// not be backed by a buffer reused across DuckDB Scan iterations.
func zipMap(cols []string, vals []any) map[string]any {
	out := make(map[string]any, len(cols))
	for i, c := range cols {
		out[c] = vals[i]
	}
	return out
}

// postBaselineColumns returns, sorted and de-duplicated, the column names
// that appear in some non-DELETE event's row_after image but are absent from
// the baseline column set — i.e. columns ADDED to the source table after the
// baseline snapshot. The mydumper writer projects every emitted row onto the
// baseline columns (rowAfterOrdered), so these columns' values would be
// dropped silently; mergeBaselineIntoWriter calls this up front to refuse the
// run instead (#602). DELETE events carry no row_after and are skipped.
func postBaselineColumns(changes map[string]*query.ResultRow, colNames []string) []string {
	return postBaselineColumnsOf(changes, colNames, nil)
}

// postBaselineColumnsOf is postBaselineColumns over changes some of whose
// rows a PostgreSQL fold put away (packed): such a row holds exactly
// packed.names, without decoding it.
func postBaselineColumnsOf(changes map[string]*query.ResultRow, colNames []string, packed *pgPackedImages) []string {
	baseline := make(map[string]struct{}, len(colNames))
	for _, c := range colNames {
		baseline[c] = struct{}{}
	}
	extra := make(map[string]struct{})
	for k, ev := range changes {
		if ev == nil || ev.EventType == event.EventDelete {
			continue
		}
		if _, ok := packed.held(k, ev); ok {
			for _, col := range packed.names {
				if _, ok := baseline[col]; !ok {
					extra[col] = struct{}{}
				}
			}
			continue
		}
		if ev.RowAfter == nil {
			continue
		}
		for col := range ev.RowAfter {
			if _, ok := baseline[col]; !ok {
				extra[col] = struct{}{}
			}
		}
	}
	if len(extra) == 0 {
		return nil
	}
	out := make([]string, 0, len(extra))
	for col := range extra {
		out = append(out, col)
	}
	sort.Strings(out)
	return out
}

// columnDefNameRe captures the name of one column definition line of a
// SHOW CREATE TABLE, the same line shape baseline.colRe scans: at least one
// leading space, a backticked name, then the type. The `\\s+` matters: a line
// colRe would skip must be skipped here too, or the column lands in the
// "declared but not held" set and is dropped instead of refused. Index and
// constraint lines never start with a backtick.
var columnDefNameRe = regexp.MustCompile("^\\s+`([^`]+)`\\s+\\S")

// generatedColumnsIn returns the columns a CREATE TABLE declares that the
// baseline built from it does NOT hold: STORED/VIRTUAL/PERSISTENT generated
// columns and MariaDB's explicit ROW START/END period columns. It does not
// classify the clause itself; baseline.ParseSchemaText is the parser that
// decided which columns went into the Parquet at dump time, so the set is
// "every column definition line" minus "what that parser keeps", and the
// guard and the dump cannot disagree on a spelling (#1624 on MariaDB's short
// `AS (expr) PERSISTENT`). A statement the parser cannot read, an empty one,
// or a PostgreSQL baseline (no CREATE TABLE) yields an empty set, which keeps
// the #602 guard exactly as strict as before for every column.
func generatedColumnsIn(createTableSQL string) map[string]struct{} {
	out := map[string]struct{}{}
	held, err := baseline.ParseSchemaText(createTableSQL)
	if err != nil || len(held) == 0 {
		return out
	}
	kept := make(map[string]struct{}, len(held))
	for _, c := range held {
		kept[c.Name] = struct{}{}
	}
	for line := range strings.SplitSeq(createTableSQL, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "PRIMARY") || strings.HasPrefix(trimmed, "UNIQUE") ||
			strings.HasPrefix(trimmed, "KEY") || strings.HasPrefix(trimmed, "CONSTRAINT") ||
			trimmed == ");" || trimmed == ")" {
			break
		}
		m := columnDefNameRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, ok := kept[m[1]]; !ok {
			out[m[1]] = struct{}{}
		}
	}
	return out
}

// generatedByName keys a schema snapshot's columns by name with their
// IsGenerated flag, the shape mergeInput.CurrentGenerated wants.
func generatedByName(cols []metadata.ColumnMeta) map[string]bool {
	out := make(map[string]bool, len(cols))
	for _, c := range cols {
		out[c.Name] = c.IsGenerated
	}
	return out
}

// droppedBaselineColumns is the symmetric counterpart of postBaselineColumns:
// it returns, sorted and de-duplicated, the baseline column names ABSENT (key
// missing — not value NULL) from some event's row image, i.e. columns DROPPED
// from the source table after the baseline snapshot. binlog_row_image=FULL
// (validated at index time) guarantees a complete image, so key absence means
// the column no longer existed at event time; a genuinely-NULL value is
// present in the map as a nil value and is never flagged. mergeBaselineIntoWriter
// calls this up front to refuse the run instead of letting rowAfterOrdered
// NULL-fill the column row by row (#843).
//
// The signal is computed during the FOLD, not here (#1097): a window whose
// last event for a post-drop-touched PK is a DELETE carries no row_after, and
// its row_before — itself a post-drop image, and the only evidence — is
// discarded by retainEvent before the change map ever reaches this function.
// foldResult.observeImages therefore narrows an intersection over BOTH images
// of every event while they are still intact, and this function does the part
// that needs colNames, which is not known until the baseline is materialized.
// A column absent from the intersection is a column some image lacked, which
// is exactly what the old per-map scan flagged.
//
// sawImage guards the degenerate case: an intersection over zero images is
// empty, which would otherwise read as "every baseline column was dropped" and
// refuse every run with no events at all.
//
// A PK with zero post-drop activity in the window remains undetectable by
// construction (no image ever samples the post-drop schema for it) and is out
// of scope here.
func droppedBaselineColumns(imageCols map[string]struct{}, sawImage bool, colNames []string) []string {
	if !sawImage {
		return nil
	}
	var out []string
	for _, col := range colNames {
		if _, ok := imageCols[col]; !ok {
			out = append(out, col)
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return out
}

// These helpers reverse the storage-side base64 encoding of BLOB/TEXT
// delta-event values for the mydumper reconstruct path (#653/#660). go-mysql
// delivers BLOB and TEXT (both MYSQL_TYPE_BLOB) as []byte, which marshalRow
// base64-encodes into the binlog_events JSON; a delta event's row_after
// therefore carries them as base64 STRINGS, which would otherwise reach
// FormatSQLValue's string branch and be written to the mydumper dump verbatim.
//
// Provenance matters: decoding is applied ONLY to event-sourced values (the
// Changes map, where every value came from binlog_events JSON), never to a
// merged row at emit time — a baseline TEXT value reaches the DuckDB scan as a
// Go string (parquet.String()), indistinguishable from a base64 event value, so
// decoding by Go-type at emit time would corrupt valid-base64 baseline text.
//
// base64StoredKind and decodeStoredBase64 mirror the decode added for the recover
// path in #653 (sibling PR #662, not yet in main); they are duplicated here
// because that copy is unexported. binaryColsFromTableMeta is the
// fulltable-specific builder. A follow-up should hoist one shared copy once both
// land (#661 is the third consumer).
// "json" is included (non-binary) as a defense-in-depth companion to #736:
// marshalRow now only promotes a []byte to raw JSON when it looks like a
// JSON container ({ or [), so a JSON column whose top-level value is itself a
// bare scalar (rare, but legal) falls through to this same base64 path
// instead of failing to round-trip.
//
// "binary"/"varbinary" are included (binary) since #756: metadata.MapRow now
// reinterprets those two DataTypes as []byte (they arrive from go-mysql as a
// raw Go string with no charset, which json.Marshal could silently corrupt to
// U+FFFD), so they take the same []byte-to-base64 storage path as BLOB and
// must be decoded the same way here.
//
// Retroactive-reclassification risk (#756, accepted): unlike BLOB/TEXT (always
// []byte-and-base64 from day one), a BINARY/VARBINARY event indexed BEFORE
// this fix was stored as a plain, non-base64 string. decodeStoredBase64 can't
// tell that apart from a post-fix base64 string, so a pre-fix value whose raw
// bytes happen to satisfy the base64 alphabet+padding decodes to different,
// wrong bytes with no error — astronomically unlikely for random binary
// content, but plausible for a VARBINARY column storing ASCII-like data. See
// the fuller rationale on the sibling copy in internal/recovery/recovery.go.
// The spatial family + VECTOR are included (binary) since #1136: go-mysql
// delivers them via decodeBlob as []byte — a geometry is MySQL's internal
// 4-byte SRID + WKB, a VECTOR is packed floats — so they take the same
// []byte-to-base64 storage path as BLOB and must be decoded the same way.
// Decoding restores exactly the bytes a raw source SELECT and a mydumper
// baseline carry, which is what makes them comparable (verify) and
// restorable (reconstruct --output-format mydumper). The retroactive-
// reclassification risk above does NOT apply to them: like BLOB they were
// []byte-and-base64 from the day they were first captured.
func base64StoredKind(dataType string) (binary, ok bool) {
	switch strings.ToLower(dataType) {
	case "blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary",
		"geometry", "point", "linestring", "polygon",
		"multipoint", "multilinestring", "multipolygon",
		// MySQL 8.0.11+ reports a GEOMETRYCOLLECTION column's DATA_TYPE as
		// "geomcollection"; MariaDB and pre-8.0.11 report "geometrycollection".
		"geometrycollection", "geomcollection",
		"vector":
		return true, true
	case "text", "tinytext", "mediumtext", "longtext", "json":
		return false, true
	default:
		return false, false
	}
}

// decodeStoredBase64 also repairs events indexed before marshalRow was fixed
// (#736) to gate on looksLikeJSONContainer: such an event may hold a
// BLOB/TEXT value mis-promoted to a bare JSON scalar (e.g. the literal string
// "false" stored as the JSON boolean false), decoding here as a Go
// bool/json.Number instead of a string. That value IS the column's original
// textual literal, so it is restored directly. A value that decoded to Go
// nil (originally the string "null") is NOT repairable — indistinguishable
// from a genuine SQL NULL — and is left as nil. This nil case, and a bare
// JSON *string* scalar (bytes like `"YWJj"`, quotes included) that was
// mis-promoted the same way, are historical-only gaps: by the time this
// runs, the pre-#736 marshalRow had already parsed the outer quotes away as
// ordinary JSON-string syntax, so the value arriving here is the
// already-quote-stripped text (`YWJj`), indistinguishable from genuine
// base64 content and wrongly re-decoded on top of the original corruption —
// not repairable, a real fix belongs at the storage encoding, out of scope
// here. A genuine JSON column captured AFTER this fix with a bare
// string-scalar value does NOT hit this gap: it takes the ordinary
// []byte-to-base64 path (same as any TEXT/BLOB), and this function correctly
// reverses it to the original bytes, quotes included — which is exactly the
// text MySQL needs to re-parse the value back into that JSON column.
func decodeStoredBase64(v any, binary bool) any {
	var text string
	switch val := v.(type) {
	case string:
		b, err := base64.StdEncoding.DecodeString(val)
		if err != nil {
			return v
		}
		if binary {
			return b
		}
		return string(b)
	case bool:
		text = strconv.FormatBool(val)
	case json.Number:
		text = string(val)
	default:
		return v
	}
	if binary {
		return []byte(text)
	}
	return text
}

// binaryColsFromTableMeta maps each BLOB/TEXT column of a table to whether it is
// binary, for decoding delta-event row_after values. Returns nil when no column
// needs decoding.
func binaryColsFromTableMeta(tm *metadata.TableMeta) map[string]bool {
	var m map[string]bool
	for _, c := range tm.Columns {
		if binary, ok := base64StoredKind(c.DataType); ok {
			if m == nil {
				m = make(map[string]bool)
			}
			m[c.Name] = binary
		}
	}
	return m
}

// mariaDBFixedColsFromTableMeta maps each MariaDB UUID/INET4/INET6 column of a
// table to its data type. These are stored base64 like BINARY, but a reader
// hands them back as TEXT: the source, mydumper and the baseline Parquet all
// carry the text form, so decoding them to bytes would make the delta side
// disagree with the baseline side of the same column. Returns nil when the
// table has none.
func mariaDBFixedColsFromTableMeta(tm *metadata.TableMeta) map[string]string {
	var m map[string]string
	for _, c := range tm.Columns {
		if metadata.MariaDBFixedWidth(c.DataType) > 0 {
			if m == nil {
				m = make(map[string]string)
			}
			m[c.Name] = c.DataType
		}
	}
	return m
}

// rowAfterOrdered walks colNames and looks up each name in rowAfter (a
// map[string]any from a binlog event's row_after image), returning a slice
// of values aligned to the baseline Parquet column order. On the baseline
// merge path both schema-drift directions are refused up front by
// mergeBaselineIntoWriter — a column ADDED after the baseline by the
// postBaselineColumns guard (#602), a column DROPPED after the baseline by
// the droppedBaselineColumns guard (#843) — so a missing key here is
// unreachable there. The NULL-fill-with-warn below remains as
// defense-in-depth and for the binlog-only fallback path
// (writeBinlogOnlyChanges), whose colNames come from a resolver snapshot
// rather than a baseline.
//
// Both baseline pass-through rows and delta-event after-images flow through
// here, so it must NOT base64-decode BLOB/TEXT values: a baseline TEXT value is
// a Go string (DuckDB scans parquet.String() as string) indistinguishable from
// a base64 event value, and decoding it would corrupt valid-base64 baseline
// text. Event values are decoded upstream, epoch-aware, before the change map
// is even built (see DecodeEventBinaries in ReconstructTable, #668).
func rowAfterOrdered(rowAfter map[string]any, colNames []string, schema, table string) []any {
	out := make([]any, len(colNames))
	for i, col := range colNames {
		v, ok := rowAfter[col]
		if !ok {
			slog.Warn("event row_after missing column present in baseline; emitting NULL",
				"schema", schema, "table", table, "column", col)
			out[i] = nil
			continue
		}
		out[i] = v
	}
	return out
}

// schemaSnapshotAt loads the schema snapshot in effect at at: the newest one
// taken at or before it. A target older than every snapshot has none (EpochAt
// would answer the first, which describes a later schema). Failures degrade to
// nil with a warning, which makes the type check compare nothing: refusing a
// fold because the snapshot history is unreadable would stop every backup.
func schemaSnapshotAt(db *sql.DB, at time.Time, latest *metadata.Resolver) (*metadata.Resolver, time.Time) {
	epochs, err := metadata.LoadSnapshotEpochs(db)
	if err != nil {
		slog.Warn("could not read the schema snapshot history; column types are not compared this run", "error", err)
		return nil, time.Time{}
	}
	id, ok := metadata.EpochAt(epochs, at)
	if !ok {
		return nil, time.Time{}
	}
	var taken time.Time
	for _, e := range epochs {
		if e.ID == id {
			taken = e.At
		}
	}
	if taken.After(at) {
		return nil, time.Time{}
	}
	if latest != nil && latest.SnapshotID() == id {
		return latest, taken // the usual case: no second load
	}
	r, err := metadata.NewResolver(db, id)
	if err != nil {
		slog.Warn("could not load the schema snapshot in effect at the target; column types are not compared this run",
			"snapshot_id", id, "error", err)
		return nil, time.Time{}
	}
	return r, taken
}

// snapshotForDDLInWindow returns the newest snapshot taken for a DDL on
// schema.table that ran in [since, until], or 0. The same second as since
// counts, as in the #1651 gate: both are whole seconds. Rows indexed before #1435
// carry an empty schema_name and match too, as in CheckDestructiveDDL: that can only
// add a comparison. Source time on detected_at against since, the host time the
// CREATE TABLE was read: clock skew moves the window by the skew.
func snapshotForDDLInWindow(ctx context.Context, db *sql.DB, schema, table string, since, until time.Time) (int, error) {
	var id sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT MAX(snapshot_id) FROM schema_changes
		WHERE (schema_name = ? OR schema_name = '') AND table_name = ?
		AND detected_at >= ? AND detected_at <= ? AND snapshot_id IS NOT NULL`,
		schema, table, since, until).Scan(&id)
	var myErr *mysqldriver.MySQLError
	if errors.As(err, &myErr) && myErr.Number == 1146 {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("check schema_changes for a DDL on %s.%s before the target: %w", schema, table, err)
	}
	return int(id.Int64), nil
}

// resolveSnapshotTable describes schema.table in snapshot id, reusing latest
// when it is that snapshot.
func resolveSnapshotTable(db *sql.DB, latest *metadata.Resolver, id int, schema, table string) (*metadata.TableMeta, error) {
	r := latest
	if r == nil || r.SnapshotID() != id {
		var err error
		if r, err = metadata.NewResolver(db, id); err != nil {
			return nil, err
		}
	}
	return r.Resolve(schema, table)
}

// s3DownloadCopySQL is the statement that downloads an S3 baseline to a local
// temp file. The copy is written with the same compression as the snapshot
// the fold writes, so the daemon's disk check (#1614), which sizes a table on
// this file, compares like with like; DuckDB's default would be larger. Both
// paths arrive already quote-escaped.
func s3DownloadCopySQL(safeSrc, safeDst string) string {
	return fmt.Sprintf("COPY (SELECT * FROM parquet_scan('%s')) TO '%s' (FORMAT PARQUET, COMPRESSION '%s')",
		safeSrc, safeDst, ParquetWriterCompression)
}

// checkMariaDBFixedTypesAgree refuses a merge whose baseline CREATE TABLE (the
// schema file the dump carries) and the index's schema snapshot (what the
// writer formats values by) disagree about whether a column is a MariaDB
// UUID/INET4/INET6. That happens after an ALTER between the two, for instance
// CHAR(36) to UUID: X'..' would load into a CHAR column, or text into a UUID
// column, and the load would succeed with wrong data. A CREATE the schema
// parser cannot read leaves nothing to compare against, and the snapshot's
// types are used as they are.
func checkMariaDBFixedTypesAgree(createSQL string, snapshotCols []metadata.ColumnMeta, schema, table string) error {
	baseCols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil
	}
	snap := make(map[string]string, len(snapshotCols))
	for _, c := range snapshotCols {
		snap[strings.ToLower(c.Name)] = strings.ToLower(strings.TrimSpace(c.DataType))
	}
	for _, c := range baseCols {
		inBase := strings.ToLower(strings.TrimSpace(c.MySQLType))
		inSnap, known := snap[strings.ToLower(c.Name)]
		if !known {
			continue
		}
		baseFixed, snapFixed := metadata.MariaDBFixedWidth(inBase) > 0, metadata.MariaDBFixedWidth(inSnap) > 0
		if (baseFixed || snapFixed) && inBase != inSnap {
			return fmt.Errorf("%s.%s: column %q is %s in the baseline but %s in the index's schema snapshot; "+
				"its values cannot be written for both, so the table is refused: take a new snapshot "+
				"(`bintrail dump`, then `bintrail baseline`) so the baseline matches the current schema",
				schema, table, c.Name, inBase, inSnap)
		}
	}
	return nil
}

// numberingCheckFor is the binlog-renumbering check a full-table run makes,
// for checkNumberingForRead or a whole-index call. Under an explicit --at it
// is the readers' form (CheckNumberingFromRead) and keeps the last note in
// *unchecked; otherwise (a snapshot refresh) it is CheckNumberingFrom, which
// reads nothing the refresh did not read before #2186.
func numberingCheckFor(ctx context.Context, db *sql.DB, anchor *query.BinlogPos, rawMark string, explicitAt bool, unchecked *string) func(ReadWindow) error {
	return func(w ReadWindow) error {
		if !explicitAt {
			return CheckNumberingFrom(ctx, db, anchor, rawMark, w)
		}
		note, err := CheckNumberingFromRead(ctx, db, anchor, rawMark, w)
		if note != "" {
			*unchecked = note
		}
		return err
	}
}

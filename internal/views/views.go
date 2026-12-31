// Package views generates DuckDB view definitions over a bintrail archive
// layout.
//
// The output is SQL TEXT and nothing else: this package never opens DuckDB, and
// `bintrail views` never executes what it prints. That is the whole design
// stance — the Parquet tier is an open layout the operator already owns, so the
// product's job is to hand them a correct schema for it, not to become the
// engine that reads it. Whatever DuckDB they already have (CLI, a notebook, an
// embedded process) runs the result, on their machine, with no result caps, no
// server and no new surface to secure.
//
// Everything here is a pure function of its Input, which is what makes the
// generated SQL golden-file testable and what keeps the discovery (index reads,
// baseline listing) in the command layer where it can be seen.
package views

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// BaselineTable names one table's Parquet file inside a baseline snapshot.
// FollowMode says how the state views reach a snapshot published after this
// file was generated. The two following modes buy the same thing by different
// means, and they do NOT cost the reader the same, which is why they are
// distinct values rather than one bool.
type FollowMode int

const (
	// FollowNone pins the views to the snapshot discovered at generation time.
	// Rows stop changing; regenerating the file is what moves them.
	FollowNone FollowMode = iota
	// FollowPointer names the baselines root's `current` symlink in every
	// path. One rename(2) moves every table at once, so no query can resolve
	// into a half-published snapshot and no two views can disagree about which
	// snapshot they are reading.
	FollowPointer
	// FollowNewest resolves the newest `_SUCCESS`-marked snapshot into a session
	// variable that every state view reads through. It is the only following
	// available on an S3 root, which has no pointer to rewrite.
	//
	// One variable, so the views agree with each other the way the pointer makes
	// them agree. What differs is WHEN: the pointer is followed per query, this
	// is resolved when the file is read. In practice that is the same session
	// boundary an S3 file already has, since its credentials do not persist
	// either.
	FollowNewest
)

// follows reports whether the state views move on their own, for the wording
// both following modes share.
func (m FollowMode) follows() bool { return m != FollowNone }

type BaselineTable struct {
	Schema string
	Table  string
	// HiddenColumns are the columns this table's view leaves out (#2529),
	// set by ApplyHidden; names compare without case.
	HiddenColumns []string
	Path          string // local path or s3:// URL of the table's .parquet file
	// Rel is Path relative to its snapshot directory ("schema/table.parquet"),
	// set by the producer under BOTH following modes. FollowNewest needs it to
	// build its view bodies at all: the following there is a SQL shape rather
	// than a path, so it rebuilds the file name against whichever snapshot the
	// query picks. FollowPointer's bodies do not need it, but the preflight
	// (#1558) does, and it asks the same question of both files, so deriving
	// the tail one way here and another way there is how the two renders would
	// come to disagree about the layout. Deriving it back out of Path in the
	// generator would be a second opinion for the same reason: the producer
	// already split it once to decide it could follow at all.
	Rel string

	// KeptGlob, when set, names the table's kept rows (#3935, MarkKeptRows),
	// and KeptPK its primary key columns: the table then gets a "since"
	// macro beside its view (kept.go).
	KeptGlob string
	KeptPK   []string
	// KeptFiles, when set, are the kept-rows files read instead of KeptGlob
	// (MarkKeptFiles), and KeptColumns the columns they hold between them,
	// lower case: a column added to the table after the last DELETE is in
	// none of them. nil when not known. KeptNone says no row was deleted
	// from the table since its server keeps them: the macro is then the
	// table itself.
	KeptFiles   []string
	KeptColumns map[string]bool
	KeptNone    bool

	// DeltaFiles is the table's chain as listed at generation (set by
	// MarkTableDeltas; empty for a legacy pair). A PINNED view names these
	// files exactly, like reconstruct does, so a neighbouring table whose
	// name starts with "<table>.<six digits>" cannot reach the view: a glob
	// would admit its pairs, and read_parquet's union_by_name would merge
	// their COLUMNS AND TYPES into the view's shape at bind time, before the
	// name filter drops their rows (verified: BIGINT and TIMESTAMP columns
	// came back VARCHAR, plus the neighbour's extra column). A FOLLOWING
	// view cannot name files that do not exist yet, so it keeps the glob
	// and that residual; baseline.TableDeltaGlobs says so.
	DeltaFiles []baseline.TableDeltaFile

	// DeltaResolved, when set, is the table's whole chain merged into one
	// pair that the daemon keeps beside the snapshots (#2231,
	// baseline.FindResolvedTableDelta; set by MarkResolvedTableDeltas). A
	// PINNED view reads the base and this pair, with no join to choose the
	// newest version of each key. DeltaFiles stays the chain: it is still
	// what the snapshot holds and what is weighed. A following view ignores
	// it: the pair belongs to one snapshot and is removed after it.
	DeltaResolved *baseline.TableDeltaFile

	// DeltaNoDead is true when the one pair a PINNED view reads the table
	// through (DeltaResolved, or the chain's only pair) has an empty posdel,
	// read from its footer (#2478; set by MarkTableDeltaDeadRows).
	// The view then reads the base without the file_row_number join that
	// removes dead rows: with none to remove, it adds up to the cost of a
	// second base read and removes nothing. A following view ignores it: a
	// later pair can hold some.
	DeltaNoDead bool

	// DeltaNoRows is true when that same pair holds no row at all, and no
	// column the table's file lacks or holds as another type (#3744; set by
	// MarkTableDeltaDeadRows, only beside DeltaNoDead). A PINNED view then
	// reads the table's file alone: the union with an upserts file of no row
	// adds nothing, and makes a count(*) read the table
	// (baseline.TableDeltaOnePairNoRowsStateSQL has the times). A following
	// view ignores it, as it ignores DeltaNoDead.
	DeltaNoRows bool

	// DeltaDeadRange, when set, bounds every dead row number of that same
	// pair, from its footer's statistics, and spans at most half the base
	// (#2478; set by MarkTableDeltaDeadRows). A PINNED view then reads the
	// base outside it as it is and joins only the rows inside it. A
	// following view ignores it, as it ignores DeltaNoDead.
	DeltaDeadRange *baseline.TableDeltaDeadRange

	// Tail, when set, is the table's tail (#2369): the newest change of each
	// key the index holds after the snapshot, in the .upserts layout, which a
	// PINNED view lays over the published state
	// (baseline.TableTailStateSQL). A following view ignores it: the file
	// belongs to one statement's moment.
	Tail *TableTail

	// Decimals are the table's DECIMAL and NUMERIC columns, which the baseline
	// writer stores as text (internal/baseline.MysqlToParquetNode says why).
	// The state view casts each one back to a number so arithmetic works
	// without the reader having to discover the storage choice through a
	// failed sum().
	Decimals []DecimalColumn
	// Datetimes are the table's DATETIME columns (set with SchemaKnown), and
	// WallClockDatetimes asks the state view to read them as what MySQL holds:
	// a wall clock with no zone. The baseline writer stores DATETIME and
	// TIMESTAMP alike as a UTC-adjusted Parquet timestamp, which DuckDB reads
	// as TIMESTAMP WITH TIME ZONE. Under a UTC session that prints the wall
	// clock and compares like MySQL does. Under any other session zone it
	// does not: the DATETIME would print shifted by the zone's offset and be
	// compared with literals and now() as an instant it never was. With the
	// flag set the view casts each one to a zone-less TIMESTAMP (the same
	// REPLACE list as the decimal casts), which is right in every zone, and
	// TIMESTAMP columns stay instants. Set by a reader that runs the script
	// under a session zone other than UTC (the MySQL-protocol port after SET
	// time_zone); everything else leaves it off and the columns as they were.
	Datetimes          []string
	WallClockDatetimes bool
	// BinaryText are the table's text columns MySQL declares under a _bin
	// collation (set with SchemaKnown). The state view gives each one byte
	// comparison (COLLATE C), so it compares, groups and sorts as on MySQL
	// whatever the session's default collation is. Without it, a session that
	// folds case to match MySQL's default (the copy's SQL session does, with
	// nocase) folds these columns too, and `code = 'ab'` matches 'AB' (#2083).
	// Only a pinned view carries it; writeStateViews says why a following
	// one does not.
	BinaryText []string
	// Columns are the table's columns in the order its CREATE TABLE declares
	// them, the order MySQL's `SELECT *` returns (set with SchemaKnown; nil
	// when that order is not known, baseline.TableFooter.Columns says when).
	// The files hold the columns sorted by name, so a view that reads them
	// with a bare star returns them in that order; a pinned view lists these
	// instead (selectList, #2111). Only a pinned view: writeStateViews says
	// why a following one does not.
	Columns []string
	// StarDiffers says why MySQL's `SELECT *` on the table returns a different
	// set of columns from the one the file holds, or "" when it returns the
	// same set (baseline.TableFooter.StarDiffers). Set with SchemaKnown.
	StarDiffers string
	// NotHeld names the columns a statement on MySQL can name and the file
	// does not hold (its generated columns, invisible or not), and
	// NotHeldUnread says that list may be short of one
	// (baseline.TableFooter.NotHeld). Set with SchemaKnown. NamesUnlikeMySQL
	// is the reader.
	NotHeld       []string
	NotHeldUnread bool
	// Temporal are the table's date, time and year columns with their MySQL
	// types, and the columns whose type is not known, with none
	// (baseline.TableFooter.Temporal). Set with SchemaKnown. TypedColumns
	// is the reader.
	Temporal []baseline.TemporalColumn
	// DistinctSafe and DistinctOther split the table's columns into those
	// whose DISTINCT values the copy counts as MySQL does and the rest
	// (baseline.TableFooter.DistinctSafe, #2532). Set with SchemaKnown.
	DistinctSafe, DistinctOther []string
	// LengthSafe and LengthOther split them into those whose LENGTH and
	// CHAR_LENGTH family the copy counts as MySQL does and the rest
	// (baseline.TableFooter.LengthSafe, #2918). Set with SchemaKnown.
	LengthSafe, LengthOther []string
	// Text are the table's text columns, each with how MySQL compares it
	// against the copy (baseline.TableFooter.Text, #2533). Set with
	// SchemaKnown.
	Text []baseline.TextColumn
	// ZeroDate are the date columns whose NULL on the copy may be a zero
	// date the source has (baseline.TableFooter.ZeroDate, #2633). Set with
	// SchemaKnown.
	ZeroDate []string
	// Float are the table's FLOAT columns (baseline.TableFooter.Float,
	// #2827). Set with SchemaKnown.
	Float []string
	// FixedPrint are the table's FLOAT and DOUBLE columns MySQL prints with
	// fixed decimals or zero padding (baseline.TableFooter.FixedPrint,
	// #2829). Set with SchemaKnown.
	FixedPrint []string
	// Unsigned are the table's UNSIGNED whole-number columns
	// (baseline.TableFooter.Unsigned, #2848). Set with SchemaKnown.
	Unsigned []string
	// Binary are the table's columns the copy holds as bytes, and Bit the BIT
	// ones among them (baseline.TableFooter.Binary, #3741). Set with
	// SchemaKnown.
	Binary, Bit []string
	// UnixTimeSafe and UnixTimeOther split the table's columns into those
	// UNIX_TIMESTAMP(col) gives the same number of on the copy as on MySQL and
	// the rest (baseline.TableFooter.UnixTimeSafe, #2493). Set with SchemaKnown.
	UnixTimeSafe, UnixTimeOther []string
	// WholeSafe and WholeOther split them into those MySQL types as a whole
	// number and the rest (baseline.TableFooter.WholeSafe, #2493). Set with
	// SchemaKnown.
	WholeSafe, WholeOther []string
	// DeltaReserved says the table has a column under a name a table delta
	// reserves (baseline.TableFooter says why). Set with SchemaKnown.
	DeltaReserved bool
	// PGCasts are the columns of a PostgreSQL source's table, each with how
	// its text is read (baseline.PGCasts, #2755). Set INSTEAD of SchemaKnown
	// and of everything set with it but Columns: a PostgreSQL file carries
	// no CREATE TABLE, and what those fields answer is asked about MySQL.
	PGCasts []baseline.PGCast
	// PGRelation is the table's shape as the PostgreSQL source recorded it
	// in the snapshot (baseline.PGRelation: OID, columns with NOT NULL and
	// default, primary key), set with PGCasts; nil for any other table. Only
	// the PostgreSQL-protocol port's catalog reads it (#2769); the views do
	// not.
	PGRelation *baseline.PGRelation
	// PGStored are the columns the table's file stores as their type
	// (baseline.TableFooter.PGStored, #3315), set with PGCasts. Their casts
	// are not applied to the file; they are applied to the text of the rows
	// beside it (pgTextParts).
	PGStored map[string]string
	// PGTypedUnusable is baseline.TableFooter.PGTypedUnusable: why the list
	// of the file's stored columns could not be used. A pinned view of the
	// table refuses, with it; a following view reads every column as text and
	// does not need the list.
	PGTypedUnusable string
	// TrimPadded reads each char(n) of the table without its padding
	// (baseline.PGPaddedToTrim), above the join of the snapshot with its
	// changes, so a key still matches by its stored value. Only the
	// PostgreSQL port asks for it (WithPaddingTrimmed).
	TrimPadded bool
	// PGPair is what was found beside a PostgreSQL table's file when it was
	// looked at (Input.MarkPGPairs, #2757); nil when it was not, and for
	// any other table. Set while the path is the local file, for a views
	// file that will name the files somewhere they cannot be looked at.
	PGPair *PGPairMark

	// SchemaKnown records whether the table's embedded CREATE TABLE was read at
	// all. It separates "this table has no decimal columns" from "we could not
	// find out", which are the same empty Decimals slice and very different
	// facts to state in a file someone reads to understand their own layout.
	SchemaKnown bool

	// Delta is true when the table has a delta beside its file in the snapshot
	// (#1638, baseline/tabledelta.go): the file alone is then the table as it
	// was when the chain of deltas started, and the state view reads the file
	// minus its dead rows plus the upserts. Set by MarkTableDeltas, or by a
	// producer that already holds the snapshot's file list. The two delta paths
	// are derived from Path (and Rel) at render time, so they follow whatever
	// respelling the producer applies to those.
	Delta bool
	// DeltaLegacy marks the v0.83.0 layout (one pair, no sequence): read with
	// the legacy state body while the snapshot is retained.
	DeltaLegacy bool
}

// DeltaUpsertsFiles is the upserts file of every pair of the table's chain, as
// the state view reads them: the listed chain, or the one v0.83.0 file. For a
// caller that sizes what a read of the table has to merge.
func (t BaselineTable) DeltaUpsertsFiles() []string {
	if t.DeltaLegacy {
		return []string{strings.TrimSuffix(t.Path, ".parquet") + baseline.TableDeltaUpsertsSuffix}
	}
	files := make([]string, 0, len(t.DeltaFiles))
	for _, f := range t.DeltaFiles {
		files = append(files, f.Upserts)
	}
	return files
}

// MarkTableDeltas sets Delta on every table that has one, with one listing per
// snapshot. Call it while Path is still the REAL path: a producer that respells
// Path afterwards (the `current` pointer, a relative root) keeps the mark.
//
// An error is returned, not swallowed: a view that silently fell back to the
// file alone would show a table as it was at the start of its chain and call
// it the snapshot's state.
func MarkTableDeltas(ctx context.Context, tables []BaselineTable) error {
	bySnapshot := map[string]map[string]*baseline.TableDeltaChain{}
	for i := range tables {
		snap := snapshotDirOf(tables[i].Path)
		deltas, ok := bySnapshot[snap]
		if !ok {
			var err error
			if deltas, err = baseline.SnapshotTableDeltaChains(ctx, snap); err != nil {
				return err
			}
			bySnapshot[snap] = deltas
		}
		c := deltas[tables[i].Path]
		tables[i].Delta = c != nil
		tables[i].DeltaLegacy = c != nil && c.Legacy
		tables[i].DeltaFiles = nil
		// The pair of the chain as it was listed before, if any.
		tables[i].DeltaResolved = nil
		tables[i].DeltaNoDead = false
		tables[i].DeltaNoRows = false
		tables[i].DeltaDeadRange = nil
		if c != nil && !c.Legacy {
			tables[i].DeltaFiles = c.Files
		}
	}
	return nil
}

// MarkResolvedTableDeltas sets DeltaResolved on every table whose chain has a
// finished resolved pair beside the snapshots (#2231). Call it after
// MarkTableDeltas and while Path is still the real path, and only for views
// that are generated per statement: the pair is the daemon's cache, removed
// once its snapshot is no longer one of the newest, so a views file that
// outlives the statement must not name it.
func MarkResolvedTableDeltas(tables []BaselineTable) {
	for i := range tables {
		tables[i].DeltaResolved = nil
		// The marks were made for the pair read before this lookup.
		tables[i].DeltaNoDead = false
		tables[i].DeltaNoRows = false
		tables[i].DeltaDeadRange = nil
		if f, ok := baseline.FindResolvedTableDelta(tables[i].Path, tables[i].DeltaFiles); ok {
			tables[i].DeltaResolved = &f
		}
	}
}

// MarkTableDeltaDeadRows marks, for every table read through one pair (the
// one a pinned view reads it through), where that pair's dead rows are
// (#2478): DeltaNoDead when its posdel is empty (a table unchanged since its
// chain started, or one that only gains rows), DeltaNoRows beside it when
// the pair's upserts are empty too (#3744), DeltaDeadRange when they all
// lie in a stretch of at most half the base (a table whose recent rows
// change). Call it after MarkResolvedTableDeltas, which decides which pair
// that is, and only for views generated per statement, like that one: the
// marks are about files as they are now.
//
// Only Parquet footers are read: the posdel's; when it holds no row, the
// upserts' and the base's too (#3744); and the base's when a range is to be
// weighed against it. A footer that cannot be read leaves its marks off,
// which keeps the join, or the union, the view has always had: the statement
// then reads the file and fails on it as it did before.
func MarkTableDeltaDeadRows(tables []BaselineTable) {
	for i := range tables {
		t := &tables[i]
		t.DeltaNoDead = false
		t.DeltaNoRows = false
		t.DeltaDeadRange = nil
		pair := t.DeltaResolved
		if pair == nil && !t.DeltaLegacy && len(t.DeltaFiles) == 1 {
			pair = &t.DeltaFiles[0]
		}
		if pair == nil {
			continue
		}
		foot, err := baseline.ReadTableDeltaPosdelFooter(pair.Posdel)
		if err != nil {
			slog.Warn("views: could not read a table delta's dead rows; the view keeps its dead-row join",
				"table", t.Schema+"."+t.Table, "path", pair.Posdel, "error", err)
			continue
		}
		if foot.Rows == 0 {
			t.DeltaNoDead = true
			// The pair removes nothing; whether it adds nothing either
			// (#3744). A footer that cannot be read, the upserts' or the
			// base's, keeps the union the view has always had, as an
			// unreadable posdel keeps its join.
			nothing, err := baseline.TableDeltaPairAddsNothing(t.Path, pair.Upserts)
			if err != nil {
				slog.Warn("views: could not tell whether a table delta holds no row; the view keeps reading it beside the table",
					"table", t.Schema+"."+t.Table, "base", t.Path, "upserts", pair.Upserts, "error", err)
			}
			t.DeltaNoRows = err == nil && nothing
			continue
		}
		if foot.Range == nil {
			continue
		}
		rows, err := baseline.TableFileRows(t.Path)
		if err != nil {
			slog.Warn("views: could not read a table file's row count; the view keeps its dead-row join",
				"table", t.Schema+"."+t.Table, "path", t.Path, "error", err)
			continue
		}
		// Past half the base, little of it skips the join, and the two
		// extra base reads can cost more than they save: with dead rows
		// spread over the whole file this form read 5 to 10 % slower
		// (DuckDB 1.4.5). Half is a chosen line, not a measured break-even.
		// A negative low end bounds nothing a row number can be, and could
		// overflow the span.
		if r := *foot.Range; r.Lo >= 0 && r.Hi-r.Lo+1 <= rows/2 {
			t.DeltaDeadRange = &r
		}
	}
}

// snapshotDirOf strips "<schema>/<table>.parquet" off a table file's path or
// s3:// URL. String surgery rather than filepath.Dir, which would clean the
// "//" out of "s3://".
func snapshotDirOf(tablePath string) string {
	for range 2 {
		i := strings.LastIndexAny(tablePath, "/\\")
		if i < 0 {
			return tablePath
		}
		tablePath = tablePath[:i]
	}
	return tablePath
}

// ArchiveGroup is one set of archived files that share a column set, as read
// back from archive_state by query.ArchiveGroups (#1535). Restated here as a
// plain struct so this package keeps generating text out of values and links
// nothing to reach the registry.
type ArchiveGroup struct {
	// Columns is the group's shared column set, lowercase. A column another
	// group has and this one does not is emitted as NULL.
	Columns []string
	// Files are the group's archived files: full local paths or s3:// URLs.
	Files []string
}

// LiveIndex names the index whose `binlog_events` the events view unions in as
// its hot leg, so a query is fresh to capture lag instead of to the archive
// retention window (#1480).
//
// The archives only hold partitions rotation has already archived. On a
// deployment measured for #1465 that left the most recent ~12 hours visible
// nowhere in the Parquet tier, which a reader of an archives-only view cannot
// distinguish from those rows not existing.
//
// It carries HOST, PORT, DATABASE and USER, which are configuration, and NEVER
// a password: this file is meant to be shared, and the header says it holds no
// credentials. The generated preamble emits the password slot empty for the
// operator to fill in their own session.
type LiveIndex struct {
	Host     string
	Port     int
	Database string
	User     string

	// BintrailID attributes the hot leg's rows, and is the ONLY signal that
	// they are attributed at all. Live binlog_events has no per-row source
	// column (the archives get theirs from the Hive path), so this can only be
	// filled when exactly one source was observed. Empty = the hot rows carry
	// NULL, and Attribution below says what was observed instead.
	//
	// One field, not a pair: an "it is attributed" flag alongside the value is
	// a pair that can desync, and the desynced state would emit an
	// attribution nobody established.
	BintrailID string

	// Attribution is consulted ONLY when BintrailID is empty, to say what was
	// observed. Its zero value is the undetermined one on purpose: a producer
	// that fills nothing must not make the file claim anything.
	Attribution LiveAttribution

	// TableColumns is the live binlog_events column set as OBSERVED on the
	// index. A column named here is selected; one that is absent is emitted as
	// NULL, because naming it would make DuckDB refuse the whole file with a
	// binder error and define no view at all.
	//
	// This is the hot leg's union_by_name: the cold leg tolerates archives
	// written before a column existed, and an index migrated to a different
	// point (the console sets EnsureSchema: false and never migrates registry
	// servers) needs exactly the same tolerance.
	//
	// Empty means NOT OBSERVED, and every column is named — the behaviour of a
	// producer that cannot probe. `bintrail views` always probes.
	TableColumns []string
}

// LiveAttribution records what the producer OBSERVED about which source the
// index serves, for the one line of the generated file that must not guess.
//
// The rule this type exists to keep is the same one Input.ArchiveDiscoveryFailed
// and Input.RegionAmbiguous keep: never state a cause the caller does not know.
// A single "unattributed" value collapsed four different observations —
// several sources, none registered, an unreadable list, a disagreement — into
// one sentence that was false for three of them.
//
// It names the OBSERVATION, never the inference. "No source is registered" is
// what the count reports; that this is a file-mode or legacy index is a guess
// about why, and it stays out of the artifact.
type LiveAttribution int

const (
	// AttributionUndetermined: nothing was established. The zero value, so an
	// Input that fills none of this says so rather than asserting.
	AttributionUndetermined LiveAttribution = iota
	// AttributionMultiSource: more than one source is registered, and a live
	// row carries no identity of its own to tell them apart by.
	AttributionMultiSource
	// AttributionUnregistered: the index registers no source id — a zero count,
	// a NULL id, or no such table at all. Every one of those is "there is no id
	// to attribute a row to", which is what the file says.
	AttributionUnregistered
)

// Input is everything Generate needs. The command layer resolves it; nothing in
// this package performs IO.
type Input struct {
	// GeneratedAt stamps the header. Passed in rather than read from the clock
	// so the output is reproducible under test.
	GeneratedAt time.Time
	// Version is the bintrail build that generated the file, for the header.
	Version string

	// ArchiveSources are the archive base paths discovered from archive_state
	// (each ending in the `bintrail_id=<id>` segment), local or s3://.
	ArchiveSources []string
	// PortableRouting is true when ArchiveSources were resolved by
	// query.PortableArchiveSources (S3 wherever the registry has one), which
	// is the only case in which the header may state that rule. It names the
	// ROUTING, not the provenance: the console SQL panel's sources also come
	// out of the registry, local-first, and leave this false. An operator who
	// named the roots with --archive-dir/--archive-s3 gets exactly what they
	// named, both of them if they passed both (#1456).
	PortableRouting bool
	// ArchiveGroups, when non-empty, REPLACES the single globbed cold leg with
	// one leg per column set (#1535). Each group names its files explicitly and
	// reads them with union_by_name = false, so the bind opens one footer per
	// GROUP instead of one per file — the cost that made a statement over the
	// events view wait on every archive ever written.
	//
	// Correctness is preserved by writing out what union_by_name was doing: a
	// column a group does not have is emitted as NULL. Absent groups keep the
	// globbed form, which is what every caller did before this existed.
	ArchiveGroups []ArchiveGroup
	// UngroupedPartitions is how many registered partitions have no recorded
	// column set. It must be zero for ArchiveGroups to be used — see
	// query.ArchiveGroups — and it is carried here so the file can SAY why it
	// still binds the slow way instead of leaving the operator to wonder.
	UngroupedPartitions int

	// ArchiveDiscoveryFailed is set when the registry could not be read at
	// all. The file then says so instead of "none registered", which would
	// state a cause the caller does not know. A bool, not the error: the
	// error text names the index host and the DB user (a dial error, a 1142),
	// and this file is meant to be shared. The text goes to the console log,
	// and to the 502 body when there is no baseline half to serve; `bintrail
	// views` fails the command instead of setting this.
	ArchiveDiscoveryFailed bool
	// ArchiveRegion pins REGION in the S3 secret. Empty = let the credential
	// chain resolve it, which is what every other bintrail S3 read does by
	// default.
	ArchiveRegion string

	// RegionAmbiguous is set when two buckets were each DETECTED in a
	// different region, so ArchiveRegion was left empty rather than pinned to
	// one of them: one secret and one s3_region cannot describe two. The file
	// states that as a fact, so the producer must not set it for a bucket that
	// merely could not be asked — an undetectable bucket is not evidence that
	// the regions differ, and claiming it would send the reader off to split a
	// file that is fine. Same rule as ArchiveDiscoveryFailed above: never state
	// a cause the caller does not know.
	RegionAmbiguous bool
	// S3Endpoint is the S3-compatible store the paths live in, when the
	// generating process was configured with one (#1454). It is a location,
	// not a credential, and belongs in the file: a reader on another machine
	// has no other way to learn that s3:// here does not mean AWS.
	S3Endpoint storage.S3Endpoint
	// BucketStores are the buckets that live in a store of their own,
	// configured per server in the console (#1575). Each becomes a secret
	// scoped to that bucket, chosen over the general one for paths under it.
	// Locations only, like S3Endpoint: the credential chain stays the reader's.
	BucketStores map[string]storage.BucketStore

	// BaselineSource is the root the snapshot below was discovered under, for
	// the header. BaselineSnapshot is that snapshot's timestamp.
	BaselineSource   string
	BaselineSnapshot time.Time
	// NewestPointer, under FollowNewest, is the snapshot name <root>/_NEWEST
	// held at generation (#2052), set only by UseNewestPointer and only when it
	// named the snapshot just discovered. Set, the file resolves the snapshot by
	// reading that object instead of listing every _SUCCESS under the root.
	NewestPointer string
	// NewerElsewhere names a snapshot that is more recent than the one this
	// file pins, found in the server's OTHER backup location (#1571).
	//
	// It is a warning and deliberately NOT a correction. This file names ONE
	// root, and every state view resolves a path under it: a reader who has
	// the local directory cannot open an s3:// path and the reverse is just
	// as true, so merging the two locations would produce views that half of
	// the readers cannot resolve. What silence cost instead was worse in a
	// quieter way — a file pinned to a week-old snapshot because the newest
	// one had already aged out of local retention, reading as current.
	NewerElsewhere       time.Time
	NewerElsewhereSource string
	// NewerElsewhereHowTo is the route THIS producer's reader can take to get
	// that snapshot instead, rendered verbatim as one comment line. Same rule
	// as LiveLegHowTo: this package states no route it cannot see, so an empty
	// value leaves the note stating the fact alone. A note that names a
	// problem and no way to act on it is where the reader stops.
	NewerElsewhereHowTo string
	// NewerElsewhereUnchecked names the other location when the look at it did
	// NOT answer, so the header can say the question is open instead of
	// rendering a file indistinguishable from one whose other location was
	// read and held nothing newer. Set only when NewerElsewhere is zero.
	NewerElsewhereUnchecked string
	// BaselineUnreadable counts the snapshot or schema directories under
	// BaselineSource that could not be read when this file was generated
	// (#1601). Non-zero means BaselineSnapshot is the newest snapshot that
	// COULD be read, not necessarily the newest one there.
	BaselineUnreadable int
	// Follow records how, if at all, the state views reach a snapshot published
	// after this file was generated (#1484, #1550). ApplyFollow is what sets
	// it; see FollowMode for what each mode costs the reader.
	Follow FollowMode
	// Baselines are the tables of the NEWEST discoverable snapshot only. An
	// older snapshot's rows are a different point in time, and a view union-ing
	// two of them would silently mix states that never coexisted.
	Baselines []BaselineTable

	// LiveIndex, when set, adds the hot leg to the events view. Nil keeps the
	// archives-only view, which is what `bintrail views` emitted before #1480
	// and what a file generated with no reachable index must still emit.
	LiveIndex *LiveIndex

	// LiveLegUnavailable is set by a producer that has no way to offer the hot
	// leg at all, so the archives-only note does not send its reader to a
	// route that surface cannot take. The console download sets it per SERVER:
	// one whose index connection is not open, or whose index DSN names a unix
	// socket, cannot carry the leg however the reader asks.
	LiveLegUnavailable bool

	// LiveLegHowTo replaces the archives-only note's "regenerate with
	// --include-live" line with the route THIS producer's reader can take. The
	// console sets it because that reader has a checkbox, not a command line,
	// and a flag they cannot pass is not remediation. One line of plain text,
	// rendered as a comment; empty keeps the CLI wording, and it is ignored
	// when LiveLegUnavailable is set (a producer with no route names none).
	LiveLegHowTo string

	// ExcludeEventColumns drops the named columns (matched case-insensitively
	// against archive.BinlogEventColumns) from the `events` view. Purely
	// mechanical here — the views package names no policy. The console SQL panel
	// (#1177) uses it to withhold the paid forensics columns (connection_id,
	// query_text, query_hash) it must not serve, the same set eventDTO omits.
	// Empty for the downloadable `bintrail views` file, which describes the
	// operator's OWN Parquet in full.
	ExcludeEventColumns []string

	// Hidden are the server's hidden rules (#2529), set by ApplyHidden: the
	// state views of hidden tables are already gone from Baselines, and the
	// events view drops their rows, strips hidden columns from the row
	// images and changed_columns, and blanks the statement text. Nil when
	// the server hides nothing.
	Hidden *hiderules.Set
	// HiddenEveryTable: the rules removed every state view there was, so
	// a copy with no view is the rules' doing, not a missing snapshot.
	HiddenEveryTable bool

	// NonUTCSession says the reader will run this script and then set a
	// session time zone other than UTC (the MySQL-protocol port after SET
	// time_zone; the script itself still pins UTC). events.commit_time is
	// built from epoch microseconds as a zone-less TIMESTAMP that means UTC,
	// which a UTC session reads right and any other zone would take for its
	// own wall clock; with this set it is emitted as the instant it is
	// (TIMESTAMP WITH TIME ZONE), like event_timestamp beside it. The state
	// views' side of the same problem is BaselineTable.WallClockDatetimes.
	NonUTCSession bool

	// OnlyViews limits the render to the views it names. Mechanical, like
	// ExcludeEventColumns above: this package decides nothing about WHICH views
	// a caller wants, it only leaves out the ones the caller did not ask for.
	// The console SQL panel (#1526) sets it to what one statement references,
	// because defining a view over Parquet binds its columns — a file read, and
	// a network round trip per file on an S3 layout — so a statement that names
	// none of them should pay for none of them.
	OnlyViews ViewSet

	// SnapshotScoped marks the file that is PUBLISHED INSIDE a snapshot,
	// beside its _SUCCESS marker (#1583). Such a file describes the one
	// snapshot it sits in and nothing else: its producer never read
	// archive_state, so the header must not claim anything about it, and the
	// events section names the wider file instead of a registry nobody
	// checked — the ArchiveDiscoveryFailed rule ("never state a cause the
	// caller does not know") applied to a producer that never asked.
	// Producers set it with Follow == FollowNone and no ArchiveSources; it
	// changes wording, never mechanism.
	SnapshotScoped bool

	// ArchivesNotAsked marks a file whose producer skipped archive_state on
	// purpose because the file holds state views only (the Overview's
	// dashboards card, #2014). The header then says the archives are not
	// part of this file instead of claiming none are registered, which the
	// producer never checked. Wording only, like SnapshotScoped.
	ArchivesNotAsked bool

	// OmitEvents leaves the events view out even when archive sources ARE
	// available. It is the DEFAULT for both file producers since #1535: binding
	// that view opens one Parquet footer per archived file at CREATE VIEW time,
	// a cost that is O(archived files) and grows forever, and it is paid before
	// the first row comes back — so a reader who only wanted their tables paid
	// the whole change log to get them.
	//
	// A separate field rather than an OnlyViews entry, because OnlyViews names
	// views INDIVIDUALLY and the state view names are settled in this package
	// (a case collision renames one, a name DuckDB keeps for itself drops one). A caller outside it cannot spell "every
	// state view but not events" without duplicating that naming.
	//
	// Composes with OnlyViews rather than replacing it: events renders only if
	// OnlyViews wants it AND this is false. The zero value is the old
	// behaviour, so the SQL panel — which decides through OnlyViews and needs
	// events whenever a statement names it — is unaffected.
	OmitEvents bool

	// Database, when set, is the DuckDB database every view of this file is
	// created in (#1874, a schema until #2013). Empty keeps the views in the
	// session's own database: demo.prices and events.
	//
	// It exists for the reader who loads one file per server into ONE session.
	// A view is named after its source schema and table and never after the
	// server, and every statement is CREATE OR REPLACE, so two servers that share
	// a schema.table overwrite each other without an error and `events` does it
	// on the first pair. With it, the two are wp.demo.prices and rds.demo.prices.
	//
	// A database holds views and schemas. Everything in this file that lives
	// OUTSIDE a database has one name per session, so it is derived from
	// Database too (see schema.go): the ATTACH alias and its secret, and the
	// session variables the following state views read through at query time. A
	// view in its own database that still read a shared variable would show
	// another server's rows, which is the overwrite again, harder to see.
	//
	// The producer validates it with ValidateDatabaseName; the generator quotes
	// it wherever it is written.
	Database string

	// Comments adds a COMMENT ON statement for every view the file defines,
	// and for the events view's main columns, after the last view
	// (writeViewComments). For the files a person loads into their own
	// DuckDB: `bintrail views`, the download, the copy beside each snapshot.
	// Off for a render that Go code executes per statement (the SQL panel,
	// the port), where it would add statements that can fail and nothing that
	// reads them.
	Comments bool
}

// ViewSet names a subset of the views an Input defines.
//
// The nil/empty distinction is the whole type: a NIL set means every view,
// which is what the downloadable file has always emitted and what any caller
// that never heard of this field gets; a non-nil set means exactly the names it
// holds, and an EMPTY non-nil set therefore means NO views at all, which is
// what `SELECT 1` needs. A bare []string could not tell those two apart.
type ViewSet map[string]bool

// wants reports whether name is in the set.
//
// The lookup is lowercased (ASCII only, as DuckDB compares names) because a set
// is built from a statement a human typed; the set's KEYS are therefore
// expected lowercase. A state view's key is the name a reader types without
// the database: demo.prices, demo."order.items" (stateKey). An
// unrecognized name is simply not wanted: this is a filter, never a validator,
// so it neither errors nor logs on one.
func (v ViewSet) wants(name string) bool {
	if v == nil {
		return true
	}
	return v[asciiLower(name)]
}

// Generate renders the complete .sql file: the explanatory header, the S3
// credential preamble when needed, and the view definitions. This is the
// artifact an operator downloads and runs in their OWN DuckDB, so the preamble
// creates a credential_chain secret and INSTALLs httpfs inline.
func Generate(in Input) string {
	var b strings.Builder
	writeHeader(&b, in)
	writeTimeZone(&b)
	if in.NeedsS3() {
		region := in.ArchiveRegion
		if in.RegionAmbiguous {
			// Enforced here, not only trusted from the producer: the file
			// STATES that no region is pinned, so emitting one anyway would
			// make the artifact contradict itself in the one place a reader
			// looks to understand why their read failed.
			region = ""
		}
		// Stays ahead of every view, and is the one statement the reordering
		// below does NOT protect anyone from: baselines can live on S3 too, so
		// a secret emitted after the state views would break the layout this
		// preamble exists to serve. Its CREATE SECRET aborts the session when
		// no credential resolves, which costs the reader every view emitted
		// after it — including purely local state views, on a layout whose
		// baselines are local and whose archives are on S3. The degrade
		// documented below is about the ATTACH, not about credentials.
		writeS3Preamble(&b, region, in.S3Endpoint, in.RegionAmbiguous, in.BucketStores)
		if in.cachesHTTPMetadata() {
			writeHTTPMetadataCache(&b)
			writeFooterPrefetch(&b, in)
		}
	}
	// Ahead of every view, and after the S3 preamble only because nothing in
	// that preamble lives in a schema.
	writeDatabase(&b, in)
	// The state views FIRST, then the ATTACH, then the events view that needs
	// it.
	//
	// `duckdb -init` aborts the session at the first error, and the ATTACH is
	// the one statement in this file that depends on reaching another machine:
	// a host that does not resolve, a password left blank, an index that is
	// down. Emitted ahead of the views, as it used to be, that single failure
	// cost the reader the whole file — no events view, no state views, nothing
	// — even though the state views read one Parquet file per table and needed
	// nothing from the index. DuckDB commits what ran before the aborting
	// statement, so moving them ahead of the ATTACH turns that total loss into
	// a degrade: the table snapshots are already created and the reader loses
	// the events view plus a message naming what could not be reached.
	//
	// "Already created" is not the same as "still reachable", and
	// writeAttachDegradeNote is where that distinction is spelled out for the
	// reader rather than assumed here.
	//
	// The events view is defined ONCE, here at the end, rather than
	// archives-only above the ATTACH and CREATE OR REPLACEd below it. Two
	// definitions would bind the archive file list twice, and that bind is the
	// expensive statement in this file: `union_by_name` opens one Parquet
	// footer per archived file before the view returns a row (#1535). Measured
	// over 120 files, the second bind costs about half the first (7.1s then
	// 3.6s), and writing it as a reference to the first view instead of
	// repeating the literal costs the same 3.6s — DuckDB re-binds a view per
	// statement, so there is no cheap way to say it twice.
	//
	// The deliberate trade: under --include-live an unreachable index costs the
	// events view ENTIRELY, not just its hot leg. The state views are what
	// survive. A leg over the archives alone would have to be paid for with a
	// second full bind on every generated file, including the ones whose index
	// is reachable.
	//
	// "Survive" is conditional on HOW the file is run, and the note the events
	// view carries says so rather than asserting the good case. Verified in
	// DuckDB v1.5.5 with a failing ATTACH: `.read` in an open session reports
	// the error and keeps going; `duckdb -init file.sql your.db` exits but the
	// views are in your.db when it is reopened; a bare `duckdb -init file.sql`
	// exits and the in-memory database dies with it, so nothing survives —
	// and that last one is an invocation `bintrail views --help` names.
	stateSurvives := writeStateViews(&b, in)
	// The preamble is gated on the events view being RENDERED, not merely on an
	// index being configured: under OnlyViews the ATTACH would otherwise be
	// emitted with no view reading through it, above a comment introducing a
	// hot leg that is not there.
	if in.LiveIndex != nil && in.OnlyViews.wants(eventsViewName) {
		writeLivePreamble(&b, in)
	}
	events := writeEventsView(&b, in, stateSurvives)
	// Last, after every view: see writeViewComments.
	writeViewComments(&b, in, events)
	return b.String()
}

// GenerateViews renders ONLY the view definitions — no header, no S3 preamble.
// It is for a caller that runs the views in a DuckDB session it already set up:
// bintrail's own S3 credential wiring (duckdbutil.EnableS3CredentialChain) is
// best-effort and tolerates an unresolved credential chain, whereas the
// download preamble's `CREATE SECRET` aborts the whole script when no
// credentials resolve. The console SQL panel (#1177) uses this so its session
// setup does not hinge on the human-facing preamble.
func GenerateViews(in Input) string {
	var b strings.Builder
	// The hot leg is dropped here rather than documented as unsupported. This
	// entry point emits no preamble, so it emits no ATTACH, so a two-leg view
	// rendered through it would reference a catalog that does not exist and
	// fail at CREATE VIEW. Nilling it makes that divergence impossible instead
	// of leaving Generate and GenerateViews with different preconditions on
	// the same Input; the caller gets the archives-only view, which is what
	// this entry point can actually back.
	in.LiveIndex = nil
	// stateSurvives is false because this entry point emits no ATTACH: with
	// nothing that can abort, there is no degrade to describe. (It also emits
	// the state views AFTER this call, so the good answer is not available
	// here either.)
	events := writeEventsView(&b, in, false)
	state := writeStateViews(&b, in)
	if !events && !state {
		// Not one view was emitted, so whatever is in the builder is comments.
		// The caller EXECUTES this text and DuckDB answers a comment-only script
		// with "empty query", which would turn "this statement needs no view"
		// into an error. An empty string is the honest instruction to run
		// nothing.
		return ""
	}
	// The database goes with the views and only with them: the empty answer
	// above stays empty, since a caller told to run nothing must not be handed
	// an ATTACH to run.
	var db strings.Builder
	writeDatabaseStatement(&db, in)
	return db.String() + b.String()
}

// NeedsS3 reports whether the rendered file will read any s3:// path. Callers
// use it to decide whether a broken S3 endpoint configuration is worth
// refusing over: a layout that is entirely local reads nothing through httpfs,
// so failing it on an unrelated environment variable blocks a render that
// would have been correct.
//
// It answers for what will actually be RENDERED, so a set OnlyViews narrows it
// the same way it narrows the output: a session built for a statement that
// names only a local state view needs no S3 credentials, even though the layout
// around it has S3 in it. With OnlyViews nil this is the whole layout, which is
// every caller outside the SQL panel.
func (in Input) NeedsS3() bool {
	// rendersEvents, not OnlyViews alone: a file that leaves the events view out
	// reads no archive path, so emitting an S3 secret for one would make the
	// whole script abort on an unresolvable credential chain for a bucket it was
	// never going to touch.
	if in.rendersEvents() {
		for _, s := range in.ArchiveSources {
			if isS3(s) {
				return true
			}
		}
	}
	for _, p := range selectedStatePlans(in) {
		if isS3(p.table.Path) {
			return true
		}
	}
	return false
}

// DefinedViews names every view this Input defines, ignoring OnlyViews: it
// answers "what could this layout define", which is what a caller filtering by
// name needs in order to tell a name it can build from one it cannot.
//
// LiveIndex is read as Generate reads it. GenerateViews nils it before
// rendering, so a caller that pairs this with THAT entry point must not set it
// either, or this would claim an events view a live-only render would emit and
// GenerateViews would not.
func (in Input) DefinedViews() []string {
	var names []string
	if in.definesEvents() {
		names = append(names, in.viewLabel(eventsViewName))
	}
	for _, p := range stateViewPlan(in) {
		if p.skip == "" {
			names = append(names, in.stateLabel(p))
		}
	}
	return names
}

// ViewName is one view an Input renders, in the parts a statement names it
// by (#2029).
type ViewName struct {
	// Schema is the DuckDB schema the view is created in: the source schema
	// for a state view, main for events.
	Schema string
	// View is the view's own name, a renamed twin's included.
	View string
	// Key is its key in a ViewSet (OnlyViews).
	Key string
}

// ViewNames lists the views a full render of this Input (OnlyViews left
// aside) creates, in emission order, for a caller that narrows the render to
// what a statement names. Not for an Input with Database set: there a view
// is three parts, and no caller narrows one.
func (in Input) ViewNames() []ViewName {
	var names []ViewName
	in.OnlyViews = nil
	if in.rendersEvents() {
		names = append(names, ViewName{Schema: "main", View: eventsViewName, Key: eventsViewName})
	}
	for _, p := range stateViewPlan(in) {
		if p.skip == "" {
			names = append(names, ViewName{Schema: p.table.Schema, View: p.view, Key: stateKey(p)})
		}
	}
	return names
}

// SelectedBaselines returns the baseline tables whose state view this Input
// would render, honoring OnlyViews. It answers "which baseline files does this
// render actually read", which is what a caller that reports on those files has
// to count over: a session built for `SELECT 1` opens none of them, so a note
// about their column types would be describing files that query never touched.
func (in Input) SelectedBaselines() []BaselineTable {
	var out []BaselineTable
	for _, p := range selectedStatePlans(in) {
		out = append(out, p.table)
	}
	return out
}

// rendersEvents reports whether THIS render will contain an events view: the
// view has to be defined at all (definesEvents) and the caller must not have
// left it out. Every sentence elsewhere in the file that points at that view
// asks this, so a filtered or state-only render cannot describe a neighbour it
// does not have.
func (in Input) rendersEvents() bool {
	return in.definesEvents() && !in.OmitEvents && in.OnlyViews.wants(eventsViewName)
}

// RendersEventsView is rendersEvents for callers outside this package: a
// producer that reports what it wrote needs the same answer the renderer used,
// or its summary line describes a different file from the one on disk.
func (in Input) RendersEventsView() bool { return in.rendersEvents() }

// RendersAnyView reports whether this Input would produce a file with at least
// one view definition in it.
//
// The two FILE producers ask it and refuse when it is false. A refusal keyed on
// the OUTCOME rather than on a flag combination is the point: `bintrail views`
// already refuses `--no-baselines` without `--include-events`, but the
// identical empty file is reached by simply not naming a baseline location, and
// that path used to render the events view, so the flip turned a useful command
// into a silently useless one (exit 0, "wrote views.sql", nothing in it).
//
// GenerateViews has its own empty-string answer for the same situation and does
// NOT go through here: its caller executes the text, so "run nothing" is a
// legitimate result there, not a mistake to report.
func (in Input) RendersAnyView() bool {
	if in.rendersEvents() {
		return true
	}
	return len(selectedStatePlans(in)) > 0
}

// definesEvents reports whether the events view is emitted at all: it needs a
// leg, and a failed discovery leaves no usable archive list whatever
// ArchiveSources holds. One predicate, shared by writeEventsView and
// DefinedViews, so the two cannot disagree about whether the view exists.
func (in Input) definesEvents() bool {
	cold := !in.ArchiveDiscoveryFailed && len(in.ArchiveSources) > 0
	return cold || in.LiveIndex != nil
}

func isS3(p string) bool { return strings.HasPrefix(p, "s3://") }

func writeHeader(b *strings.Builder, in Input) {
	fmt.Fprintf(b, "-- DuckDB views over a bintrail archive layout.\n")
	fmt.Fprintf(b, "-- Generated by bintrail %s at %s.\n",
		orUnknown(in.Version), in.GeneratedAt.UTC().Format(time.RFC3339))
	b.WriteString("--\n")
	b.WriteString("-- THIS FILE IS A SNAPSHOT OF THE LAYOUT, NOT A LIVE BINDING. ")
	// The events view follows the layout only when it is GLOBBED. A grouped one
	// (#1535) names its archived files one by one, which is what buys the cheap
	// bind and what costs the self-updating: partitions archived later are not
	// in it. Every sentence below that says the file keeps up with rotation is
	// gated on this, because getting it wrong is worse than saying nothing —
	// the reader keeps a file that quietly stopped covering the recent end of
	// their history.
	grouped := len(in.ArchiveGroups) > 0
	// checksSnapshot, not Follow.follows(), for the sentence below that names
	// the dropped-table check. The two are the same today for every render a
	// producer makes, and they come apart for a filtered one: writeStateViews
	// returns before the preflight when OnlyViews selected no state view, so a
	// file could promise a check it does not contain. Deriving the promise from
	// the same plan the writer uses is what keeps them coextensive rather than
	// merely equal today.
	checks := in.checksSnapshot()
	if in.Follow.follows() {
		// The state views follow too, so the sentence above is now only about
		// SHAPE. Say which shape, concretely: a reader who knows a new table
		// will not appear on its own can schedule a regeneration; one told
		// only "not a live binding" cannot tell what still needs doing.
		//
		// Which MECHANISM follows is named rather than glossed as "follow":
		// the two do not fail the same way, and the reader who has to reason
		// about a mid-session refresh needs to know which one is in the file.
		how := "follow the `" + baseline.CurrentLinkName + "` pointer"
		if in.Follow == FollowNewest {
			how = "select the newest completed snapshot"
			if in.NewestPointer != "" {
				how = "follow the `" + baseline.NewestPointerName + "` pointer"
			}
		}
		if in.rendersEvents() && grouped {
			b.WriteString("The events view below\n")
			b.WriteString("-- names the archived files it reads one by one, so partitions archived\n")
			b.WriteString("-- after this file was written are NOT in it, with no error and no warning:\n")
			b.WriteString("-- a query over the most recent hours simply returns nothing for them.\n")
			b.WriteString("-- Regenerate on the schedule your rotation archives on. The baseline state\n")
			b.WriteString("-- views do " + how + ", so a refreshed baseline reaches them\n")
		} else if in.rendersEvents() {
			b.WriteString("The globs below\n")
			b.WriteString("-- keep picking up newly rotated partitions, and the baseline state views\n")
			b.WriteString("-- " + how + ", so a refreshed baseline reaches them\n")
		} else {
			b.WriteString("The baseline state\n")
			b.WriteString("-- views " + how + ", so a refreshed baseline reaches them\n")
		}
		b.WriteString("-- on its own. What does NOT follow is this file's idea of the SHAPE of the\n")
		b.WriteString("-- data: which views exist, and how each DECIMAL column is read, were decided\n")
		b.WriteString("-- from the snapshot named below. Re-run `bintrail views` (or download the file\n")
		b.WriteString("-- again from the web interface) after a table is added or dropped, after a\n")
		b.WriteString("-- column changes type, and whenever archive sources are added or removed.\n")
		b.WriteString("--\n")
		b.WriteString("-- Which of those you will notice follows one rule: this file names only the\n")
		b.WriteString("-- PATHS and the DECIMAL columns, so only those two can fail. ")
		if checks {
			b.WriteString("A table that\n")
			b.WriteString("-- leaves the newest snapshot is caught by the check below, which names the\n")
			b.WriteString("-- table and stops before any view is created; a DECIMAL column renamed or\n")
			b.WriteString("-- dropped fails the script at its own view.\n")
		} else {
			b.WriteString("A table that\n")
			b.WriteString("-- leaves the newest snapshot stops resolving, and the read fails at its own\n")
			b.WriteString("-- view; so does a DECIMAL column renamed or dropped.\n")
		}
		b.WriteString("-- Everything else is QUIET, because `SELECT *` passes it through untouched:\n")
		b.WriteString("-- a table added to the source has no view here, a DECIMAL whose scale grew is\n")
		b.WriteString("-- read at the old scale with the extra digits rounded away, a column that\n")
		b.WriteString("-- changes to some other type arrives as whatever the new file holds (an\n")
		b.WriteString("-- ORDER BY can start sorting text), and an archive source added later is\n")
		b.WriteString("-- simply not here. None of those raise an error.\n")
	} else if in.rendersEvents() && grouped {
		b.WriteString("The events view below\n")
		b.WriteString("-- names the archived files it reads, one by one, and the baseline state views\n")
		b.WriteString("-- point at ONE snapshot. NOTHING here updates itself: partitions archived\n")
		b.WriteString("-- after this file was written are not in it, with no error and no warning —\n")
		b.WriteString("-- a query over the most recent hours simply returns nothing for them.\n")
		b.WriteString("-- Regenerate this file on the schedule your rotation archives on, and after\n")
		b.WriteString("-- taking or refreshing a baseline, and whenever archive sources are added or\n")
		b.WriteString("-- removed. Re-run `bintrail views`, or download the file again from the\n")
		b.WriteString("-- web interface.\n")
	} else if in.rendersEvents() {
		// The one self-following half of the file, and only the events view
		// has it: its globs are evaluated per query. Claimed only when that
		// view is actually here, or a state-only file would promise a
		// following it does no part of.
		b.WriteString("The globs below\n")
		b.WriteString("-- keep picking up newly rotated partitions on their own, but the baseline\n")
		b.WriteString("-- state views point at ONE snapshot. Re-run `bintrail views` (or download the\n")
		b.WriteString("-- file again from the web interface) after taking or refreshing a baseline,\n")
		b.WriteString("-- and whenever archive sources are added or removed.\n")
	} else if in.SnapshotScoped {
		b.WriteString("The baseline state\n")
		b.WriteString("-- views point at the snapshot this file was published with, and that is the\n")
		b.WriteString("-- point of this copy: it sits beside the files it names, so it cannot\n")
		b.WriteString("-- disagree with them. A newer snapshot carries its own copy of this file,\n")
		b.WriteString("-- beside its own data.\n")
	} else {
		b.WriteString("The baseline state\n")
		b.WriteString("-- views point at ONE snapshot. Re-run `bintrail views` (or download the file\n")
		b.WriteString("-- again from the web interface) after taking or refreshing a baseline.\n")
	}
	// The sentence above covers an operator who takes baselines by hand: the
	// refresh is something they DO, so regenerating is the next thing they do.
	// It does not cover --baseline-refresh-interval, where the snapshot is
	// published on a timer and nobody performs an action this advice can attach
	// to (#1484). Naming the flag WITH its binary is what separates the two
	// readers, and `bintrail views` is not that binary.
	//
	// Two renderings, one for each behaviour, rather than one paragraph plus a
	// caveat: the pinned half warns that the rows stop changing, and under
	// following that warning is simply false. The pinned arm stays phrased so
	// it holds with no state views at all ("ANY state view below"); the
	// following arms may assert they exist, because ApplyFollow only ever
	// leaves Follow set alongside a non-empty Baselines.
	//
	// "nothing regenerates this file", NOT "nothing re-runs this command": the
	// console download is produced by a page, not a command, which is the same
	// distinction Input.LiveLegUnavailable exists to make. The paragraph above
	// already names both routes.
	b.WriteString("--\n")
	switch {
	case in.Follow == FollowNewest:
		// The same paragraph as the pointer arm up to the last two sentences,
		// which is where the two mechanisms actually differ. Stating the
		// weaker guarantee is not optional: a reader who was told "a single
		// step" would reasonably assume the whole file moves together, and
		// here it does not.
		b.WriteString("-- A daemon running `bintrail-console watch --baseline-refresh-interval`\n")
		b.WriteString("-- publishes a new snapshot every interval, and the state views below move to\n")
		b.WriteString("-- it once it completes. They resolve which one ONCE, when this file is read,\n")
		b.WriteString("-- so every state view shows the same snapshot and none of them can drift\n")
		b.WriteString("-- apart mid-session. A refresh published while you are working is picked up\n")
		b.WriteString("-- by reading this file again, which is already what an S3 session needs to do\n")
		b.WriteString("-- for the secret above.\n")
		if in.NewestPointer != "" {
			// The one way the pointer is weaker than the listing it replaces,
			// stated where the reader decides whether to trust the rows.
			b.WriteString("-- Which snapshot is newest comes from the root's `" + baseline.NewestPointerName + "` pointer, which a\n")
			b.WriteString("-- baseline upload moves. It stays on the previous snapshot (no error here) when\n")
			b.WriteString("-- a snapshot is published by a build that predates the pointer, copied into the\n")
			b.WriteString("-- root by hand, or uploaded while the pointer could not be written (the upload\n")
			b.WriteString("-- logs that as an ERROR); and two processes uploading to one root can move it\n")
			b.WriteString("-- back. If the pointer is deleted, reading this file fails with a 404 on it:\n")
			b.WriteString("-- generate the file again and it lists the root instead.\n")
		}
		b.WriteString("-- That choice lives in a SESSION variable, and views persist while a session\n")
		b.WriteString("-- variable does not: a database file that saved these views lists them all in\n")
		b.WriteString("-- a new session, and every read raises until this file's SET VARIABLE\n")
		b.WriteString("-- statement is run again in that session.\n")
	case in.Follow == FollowPointer:
		// The paragraph this replaces exists because a timer-published
		// snapshot has no operator action to attach "regenerate" to. Following
		// removes that need for ROWS and leaves it for SHAPE, so the same
		// reader is now told the one thing still on their plate.
		b.WriteString("-- A daemon running `bintrail-console watch --baseline-refresh-interval`\n")
		b.WriteString("-- publishes a new snapshot every interval, and the state views below move to\n")
		b.WriteString("-- it when it completes. Replacing the pointer is a single step, so no path\n")
		b.WriteString("-- ever resolves into a half-published snapshot, and a query already running\n")
		b.WriteString("-- finishes against the files it opened. Two views resolved either side of that\n")
		b.WriteString("-- one step can still land on different snapshots; the window is the swap\n")
		b.WriteString("-- itself, not the hours a file left behind would span.\n")
	case in.SnapshotScoped:
		b.WriteString("-- A daemon running `bintrail-console watch --baseline-refresh-interval`\n")
		b.WriteString("-- publishes a new snapshot every interval, and each one is published with\n")
		b.WriteString("-- its own copy of this file. This copy stays bound to the snapshot it sits\n")
		b.WriteString("-- in: its rows never change, and the newer rows are beside the newer\n")
		b.WriteString("-- snapshot's own copy.\n")
	default:
		b.WriteString("-- A daemon running `bintrail-console watch --baseline-refresh-interval`\n")
		b.WriteString("-- publishes a new snapshot every interval, and nothing regenerates this file.\n")
		b.WriteString("-- Any state view below stays bound to the snapshot it was generated against,\n")
		b.WriteString("-- with no error and no warning: its rows just stop changing. Regenerate this\n")
		b.WriteString("-- file on the same schedule that refresh runs on.\n")
	}
	b.WriteString("--\n")
	b.WriteString("-- Nothing here writes: every view is a read over Parquet files you already own.\n")
	b.WriteString("--\n")
	if in.Comments {
		b.WriteString("-- The COMMENT statements at the end describe each view, for tools and\n")
		b.WriteString("-- assistants that read DuckDB comments. They run after every view is\n")
		b.WriteString("-- created, so one that fails costs no view.\n")
		b.WriteString("--\n")
	}

	// The path choice is stated where the paths are listed, and only when a
	// choice was made over a real listing: portable routing names an archive
	// registered with both a local path and an S3 location by the S3 one,
	// because this file is meant to run on a machine that is not the one the
	// local path belongs to (#1456). Explicitly named roots are listed as
	// named, and a failed read lists nothing, so neither gets the sentence.
	// Baseline state views are out of it on purpose: they point wherever the
	// baseline root points.
	if in.PortableRouting && !in.ArchiveDiscoveryFailed {
		b.WriteString("-- Archive sources (an archive registered with both a local path and an S3\n")
		b.WriteString("-- location is listed by its S3 location, so those reads work from another\n")
		b.WriteString("-- machine; a local path below means the registry holds no S3 location this\n")
		b.WriteString("-- file can use):\n")
	} else {
		b.WriteString("-- Archive sources:\n")
	}
	switch {
	case in.SnapshotScoped:
		// This producer never asked archive_state, so the two claims below are
		// not available to it — the same never-state-a-cause-you-do-not-know
		// rule ArchiveDiscoveryFailed keeps, from the other side.
		b.WriteString("--   (out of scope: this file describes the one snapshot it was published\n")
		b.WriteString("--   with; `bintrail views` writes the file that also reads the archived\n")
		b.WriteString("--   change log)\n")
	case in.ArchivesNotAsked:
		b.WriteString("--   (not part of this file, which holds the snapshot's tables only)\n")
	case in.ArchiveDiscoveryFailed:
		b.WriteString("--   (could not be read from archive_state; the log of the run that wrote\n--   this file has the error)\n")
	case len(in.ArchiveSources) == 0:
		b.WriteString("--   (none registered in archive_state: no rotated partitions have been archived yet)\n")
	}
	for _, s := range in.ArchiveSources {
		fmt.Fprintf(b, "--   %s\n", commentSafe(s))
	}
	b.WriteString("-- Baseline snapshot:\n")
	switch {
	case len(in.Baselines) == 0 && in.BaselineSource == "":
		b.WriteString("--   (no baseline source given: pass --baseline-dir or --baseline-s3)\n")
	case len(in.Baselines) == 0:
		fmt.Fprintf(b, "--   (none discoverable under %s)\n", commentSafe(in.BaselineSource))
		if in.BaselineUnreadable > 0 {
			// "None discoverable" over a directory that could not be opened
			// is the issue's shape at its worst: the file asserts no backup is
			// there while one exists (#1601).
			fmt.Fprintf(b, "--   NOTE: %d snapshot director(y/ies) under this location could not be read\n"+
				"--   (the log has the error), so a snapshot may exist there that this file\n"+
				"--   does not name.\n", in.BaselineUnreadable)
		}
	case in.SnapshotScoped && in.BaselineSource == ".":
		// The tarball's copy (#1583): paths spelled "./schema/table.parquet".
		// Guarded by INTENT, not by the path value alone: `bintrail views
		// --baseline-dir .` reaches this function with BaselineSource "." and
		// SnapshotScoped false, and the tarball wording would misdescribe it
		// three ways at once — "this archive" for a CLI file, a
		// one-level-too-deep "run from inside" remediation, and a followed
		// file stripped of the pointer line that separates it from a pinned
		// one. Only snapshotViewsRelative pairs the dot root with the scope.
		// Relative is the point — it survives being unpacked anywhere, moved
		// later, or handed to someone else, because nothing inside names a
		// place — and the price is stated with it: DuckDB resolves relative
		// paths against the PROCESS working directory, not against this file.
		fmt.Fprintf(b, "--   this archive, taken at %s (%d table(s))\n",
			in.BaselineSnapshot.UTC().Format(time.RFC3339), len(in.Baselines))
		b.WriteString("--   Paths are relative: run DuckDB from inside the unpacked folder (the one\n")
		b.WriteString("--   holding the schema directories). From anywhere else the reads fail with\n")
		b.WriteString("--   DuckDB's own \"No files found\" naming the exact relative path.\n")
	default:
		// commentSafe on the SOURCE as well as the sentence: a registry entry's
		// baseline path is operator-supplied and unvalidated for newlines, and
		// one here would end the comment and leave the rest of the path on a
		// line DuckDB executes. The HowTo beside it is a compile-time
		// constant; this one is not, which is the half that needed it.
		fmt.Fprintf(b, "--   %s at %s (%d table(s))\n",
			commentSafe(in.BaselineSource), in.BaselineSnapshot.UTC().Format(time.RFC3339), len(in.Baselines))
		if in.BaselineUnreadable > 0 {
			// Say the listing was partial. A file that pins a snapshot and says
			// nothing reads as "this is the newest one here", and a newer
			// snapshot in a directory the console could not read would then
			// be found by nobody.
			fmt.Fprintf(b, "--   NOTE: %d snapshot director(y/ies) under this location could not be read\n"+
				"--   (the log has the error), so a newer snapshot than the one pinned\n"+
				"--   above may exist there.\n", in.BaselineUnreadable)
		}
		switch {
		case !in.NewerElsewhere.IsZero():
			fmt.Fprintf(b, "--   NOTE: a newer snapshot (%s) exists under %s, which this file does\n"+
				"--   not read. A file names one location, and its paths only resolve there.\n",
				in.NewerElsewhere.UTC().Format(time.RFC3339), commentSafe(in.NewerElsewhereSource))
			if in.NewerElsewhereHowTo != "" {
				fmt.Fprintf(b, "--   %s\n", commentSafe(in.NewerElsewhereHowTo))
			}
		case in.NewerElsewhereUnchecked != "":
			// Say the check did not answer. Silence here is indistinguishable
			// from "the other location holds nothing newer", and the two lead
			// to opposite actions. Same shape as the archive half above.
			fmt.Fprintf(b, "--   (whether %s holds a newer snapshot could not be read; the\n"+
				"--   log of the run that wrote this file has the error)\n", commentSafe(in.NewerElsewhereUnchecked))
		}
		switch in.Follow {
		case FollowPointer:
			// Name the timestamp AND the pointer: the timestamp is what the
			// column types were read from, the pointer is what the views
			// actually open. Reporting only one of the two would make a
			// followed file indistinguishable from a pinned one.
			fmt.Fprintf(b, "--   read through %s/%s, which is that snapshot right now\n",
				commentSafe(strings.TrimSuffix(in.BaselineSource, "/")), baseline.CurrentLinkName)
		case FollowNewest:
			// Same job as the pointer line, and the same reason: the timestamp
			// above is where the column types came from, not what the views
			// open. What they open is decided per read.
			if in.NewestPointer != "" {
				fmt.Fprintf(b, "--   read through the snapshot %s/%s names, which is that one right now\n",
					commentSafe(strings.TrimSuffix(in.BaselineSource, "/")), baseline.NewestPointerName)
			} else {
				b.WriteString("--   read through the newest `_SUCCESS` snapshot, which is that one right now\n")
			}
		}
		// A local root resolves on ONE machine, and this file travels: the
		// console serves it to a browser, and a generated file is meant to be
		// copied around. Said here, beside the path, because without it the
		// mismatch surfaces as DuckDB's "No files found", which reads as a
		// missing or corrupt backup rather than as the right file on the wrong
		// host. An s3:// root needs no such line; that is what it is for.
		if !isS3(in.BaselineSource) {
			b.WriteString("--   a directory, so the state views resolve only where it is mounted,\n")
			b.WriteString("--   at exactly this path\n")
		}
	}
	b.WriteString("\n")
}

func orUnknown(s string) string {
	if strings.TrimSpace(s) == "" {
		return "(unknown version)"
	}
	return s
}

// writeS3Preamble mirrors what duckdbutil.EnableS3CredentialChain configures on
// every DuckDB session bintrail opens, so a query that works through `bintrail
// query --archive-s3` works the same way pasted into a bare DuckDB.
//
// The credential-chain form is deliberate and is the reason this file is safe to
// paste into a notebook or share with a colleague: it resolves whatever the
// environment already has (instance role, SSO profile, env vars) and puts NO key
// material in the generated text.
// writeTimeZone pins the session to UTC, which is the one statement in this file
// that is neither a view nor a way to reach storage.
//
// It is here because leaving it out is wrong QUIETLY. The archives store
// event_timestamp as TIMESTAMP WITH TIME ZONE, so the session's zone decides
// both how it prints and where date_trunc puts a day boundary; DuckDB defaults
// to the machine's zone, and a reader west of UTC gets buckets that disagree
// with the console, with the MCP tools and with every timestamp dbtrail records,
// without anything failing. The guide used to carry this as a step the reader
// performed by hand, which made a silent wrong answer the default for anyone who
// skipped it.
//
// Emitted, not enforced: the comment says what it did so a reader who would
// rather work in their own zone can change one line.
func writeTimeZone(b *strings.Builder) {
	b.WriteString("-- Timestamps are recorded in UTC, and the archives carry the zone, so the\n")
	b.WriteString("-- session's setting decides how they print and where date_trunc puts a day\n")
	b.WriteString("-- boundary. Pinned to UTC here so the numbers match the web interface. Change\n")
	b.WriteString("-- it if you would rather read in your own zone.\n")
	b.WriteString("SET TimeZone = 'UTC';\n\n")
}

// prefetchVar holds the count the footer prefetch returns, and prefetchAllVar
// whether this DuckDB is new enough to profit from it. Nothing else reads
// them; SET VARIABLE is how a statement runs without printing a row.
const (
	prefetchVar    = "bintrail_footers_read"
	prefetchAllVar = "bintrail_prefetch_all"
)

// prefetchFiles is every Parquet file the state views below open when they
// are CREATED, in the order they name them: each table's file and, for a
// chain named file by file, every upserts file (read with union_by_name, so
// each footer is opened) and the FIRST posdel file only (read without it, so
// the bind opens one; measured in the HTTP log). A chain read through globs
// (legacy pairs, an unlisted chain) is left out: a glob is not a file.
//
// A path holding a glob character is left out too: the function this list is
// handed to takes each entry as a glob, and the views, which name such a file
// through fileGlob (#2235), read its footer at their own statement instead.
func prefetchFiles(in Input) []string {
	var out []string
	seen := map[string]bool{}
	add := func(p string) {
		if strings.ContainsAny(p, "*?[{") {
			return
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	for _, p := range selectedStatePlans(in) {
		t := p.table
		add(t.Path)
		if t.Delta && !t.DeltaLegacy {
			for i, f := range t.DeltaFiles {
				if i == 0 {
					add(f.Posdel)
				}
				add(f.Upserts)
			}
		}
	}
	return out
}

// writeFooterPrefetch reads the footer of every file the state views open, in
// ONE statement, ahead of them (#2053). DuckDB binds a view when it is
// created, and binding opens each file it names: one HEAD and one footer GET,
// one view after another, so from outside AWS a 17-table snapshot took 43 s
// to load (91 files at the internet's round trip). One multi-file read fetches
// those footers in parallel, and from DuckDB 1.5 on the binds below find them
// in its external file cache: the same file loads in 5.6 s.
//
// Gated on that version, measured rather than assumed: 1.2 to 1.4 re-read
// every file at bind anyway, so the prefetch only ADDED its own time (89 s
// against 50 s), and 1.1 has no parquet_metadata_cache to fall back on. The
// gate detects validate_external_file_cache, a setting that arrived with the
// cache the gain comes from, instead of comparing version strings, and also
// requires that cache to be ON: a 1.5 reader that turned it off pays what 1.4
// pays. Older
// readers read the first file only (parquet_file_metadata refuses an empty
// list), which the first view opens anyway.
//
// Only where the HTTP metadata cache is on: without it every bind re-checks
// each file with a HEAD of its own and the prefetch would buy nothing.
func writeFooterPrefetch(b *strings.Builder, in Input) {
	files := prefetchFiles(in)
	if len(files) == 0 {
		return
	}
	all, read := in.sessionName(prefetchAllVar), in.sessionName(prefetchVar)
	b.WriteString("-- Reads the footer of every file the views below open, all at once, so\n")
	b.WriteString("-- creating them does not fetch those footers one after another. That needs\n")
	b.WriteString("-- DuckDB 1.5 or newer; an older DuckDB reads one file here and loads the\n")
	b.WriteString("-- views at its usual pace. If this fails naming a file, that file was removed\n")
	b.WriteString("-- after this file was written: generate it again.\n")
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT count(*) = 2 FROM duckdb_settings() WHERE name = 'validate_external_file_cache' OR (name = 'enable_external_file_cache' AND lower(value) = 'true'));\n", all)
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT count(*) FROM parquet_file_metadata(CASE WHEN getvariable('%s') THEN [\n", read, all)
	for i, f := range files {
		sep := ","
		if i == len(files)-1 {
			sep = ""
		}
		fmt.Fprintf(b, "  %s%s\n", sqlString(f), sep)
	}
	fmt.Fprintf(b, "] ELSE [%s] END));\n\n", sqlString(files[0]))
}

// cachesHTTPMetadata reports whether the file turns on DuckDB's HTTP metadata
// cache (#2051): its state views are pinned and read S3, and it reads no
// archive from S3. The setting covers the whole DuckDB session, not this
// file's views, so the events view rules it out: an hour's archive keeps one
// key and is uploaded again when a partition is archived a second time
// before it is dropped, and with the cache on a reader would keep the first
// upload's size and bytes.
func (in Input) cachesHTTPMetadata() bool {
	if in.Follow.follows() {
		return false
	}
	if in.rendersEvents() {
		for _, s := range in.ArchiveSources {
			if isS3(s) {
				return false
			}
		}
	}
	// Only reached from inside NeedsS3, so a state view here reads S3.
	return len(selectedStatePlans(in)) > 0
}

// writeHTTPMetadataCache turns on DuckDB's HTTP metadata cache for a file
// pinned to one snapshot (#2051). DuckDB keeps the bytes it reads from S3 for
// the session, but by default re-checks every cached file with a HEAD before
// each query, one after another: ~0.5 s per file from outside AWS, so a query
// over data already in memory still took seconds. A pinned file only names
// files that never change once published, so the check can only ever say
// "unchanged". Not for a following file, whose views move to a newer
// snapshot. This setting exists since DuckDB 1.1; validate_external_file_cache
// would do the same but only exists from 1.5, and an unknown setting stops
// the whole file from loading.
func writeHTTPMetadataCache(b *strings.Builder) {
	b.WriteString("-- The snapshot files below never change once published, so DuckDB need not\n")
	b.WriteString("-- ask S3 again before every query whether each one changed. This setting\n")
	b.WriteString("-- covers this whole DuckDB session, not only these views: if the same session\n")
	b.WriteString("-- also reads S3 objects of yours that do change, turn it back off with\n")
	b.WriteString("-- RESET enable_http_metadata_cache;\n")
	b.WriteString("SET enable_http_metadata_cache = true;\n\n")
}

func writeS3Preamble(b *strings.Builder, region string, ep storage.S3Endpoint, ambiguousRegion bool, stores map[string]storage.BucketStore) {
	b.WriteString("-- S3 setup, mirroring what bintrail's own DuckDB sessions configure.\n")
	if ep.Set() {
		fmt.Fprintf(b, "-- s3:// paths here live in an S3-compatible store at %s, not in AWS.\n", ep.URL)
	}
	if ambiguousRegion {
		b.WriteString("-- No region is pinned below: two of the buckets this file reads were\n")
		b.WriteString("-- each detected in a DIFFERENT region, and one secret cannot name two.\n")
		b.WriteString("-- Your own AWS configuration resolves one of them; the other rejects a\n")
		b.WriteString("-- request signed for it. Split those reads into one file per region, or\n")
		b.WriteString("-- add a second scoped secret for the odd bucket out.\n")
	}
	b.WriteString("INSTALL httpfs; LOAD httpfs;\n")
	b.WriteString("INSTALL aws; LOAD aws;\n")
	// Ahead of the secret, and not only inside it: an interactive DuckDB
	// CONTINUES past a failed statement, so a session where the credential
	// chain resolves nothing (an offline laptop, expired SSO, no aws
	// extension) would skip the secret and read AWS with whatever ambient keys
	// it finds — the same hole the daemon's own routing closes. The two
	// mechanisms are independent: a secret's ENDPOINT does not set these, and
	// these do not populate the secret.
	//
	// From duckdbutil's own list, not a copy of it: the copy drifted once
	// already, losing s3_region.
	for _, stmt := range duckdbutil.S3SettingStatements(region, ep) {
		fmt.Fprintf(b, "%s;\n", stmt)
	}
	secret := "CREATE OR REPLACE SECRET bintrail_s3_chain (TYPE s3, PROVIDER credential_chain" +
		duckdbutil.S3SecretClauses(region, ep) + ");\n"
	b.WriteString(secret)
	// Per-bucket stores, from duckdbutil's own renderer for the same reason
	// as the settings above: the file must name the store this process reads
	// each bucket from, and a second copy of that list would drift.
	if scoped := duckdbutil.BucketStoreSecretStatements(stores); len(scoped) > 0 {
		b.WriteString("-- Buckets that live in a store of their own (set per server in the web\n")
		b.WriteString("-- interface). Each secret below is scoped to one bucket and is the one\n")
		b.WriteString("-- DuckDB picks for paths under it; the general secret above covers every\n")
		b.WriteString("-- other bucket.\n")
		if anyStoreHasKeys(stores) {
			b.WriteString("-- Some of these buckets sign with keys set in the web interface, which this\n")
			b.WriteString("-- file never carries: the credential chain where you run it must hold keys\n")
			b.WriteString("-- each of those stores accepts.\n")
		}
		for _, stmt := range scoped {
			fmt.Fprintf(b, "%s;\n", stmt)
		}
	}
	// The secret is TEMPORARY on purpose, and the file says so where the
	// operator will look when a reopened database file cannot read S3. The
	// PERSISTENT form is not offered: DuckDB resolves the credential chain at
	// creation and writes the resulting keys to ~/.duckdb/stored_secrets, which
	// would make a file that promises "no credentials" plant them on disk
	// (#1456).
	b.WriteString("-- This secret lives only in this DuckDB session. Views persist in a database\n")
	b.WriteString("-- file; secrets do not. Reopening that file later and querying S3 fails with\n")
	b.WriteString("-- \"No credentials are provided\": run this file again in every session that\n")
	b.WriteString("-- reads S3 (`.read views.sql`, or `duckdb -init views.sql your.db`).\n")
	b.WriteString("-- Do not make it PERSISTENT: DuckDB would resolve your credential chain now\n")
	b.WriteString("-- and store the resulting keys on disk.\n")
	b.WriteString("-- No credentials appear in this file by design. If the credential chain is not\n")
	b.WriteString("-- available where you run this, replace the secret above with explicit keys:\n")
	b.WriteString("--   CREATE OR REPLACE SECRET bintrail_s3_chain (\n")
	if ep.Set() {
		b.WriteString("--     TYPE s3, KEY_ID '…', SECRET '…', REGION '…',\n")
		fmt.Fprintf(b, "--     ENDPOINT %s, URL_STYLE %s, USE_SSL %t);\n",
			sqlString(ep.Host()), sqlString(map[bool]string{true: "path", false: "vhost"}[ep.PathStyle]), ep.UseSSL())
	} else {
		b.WriteString("--     TYPE s3, KEY_ID '…', SECRET '…', REGION '…');\n")
	}
	b.WriteString("\n")
}

// eventTypeCase renders the numeric event_type as its name. The mapping is
// event.EventInsert/Update/Delete; an unknown code renders as its own number
// rather than NULL, so a future event type shows up as an unfamiliar value
// instead of silently disappearing from a filtered query.
const eventTypeCase = "CASE \"event_type\"\n" +
	"      WHEN 1 THEN 'INSERT'\n" +
	"      WHEN 2 THEN 'UPDATE'\n" +
	"      WHEN 3 THEN 'DELETE'\n" +
	"      ELSE CAST(\"event_type\" AS VARCHAR)\n" +
	"    END AS \"event_type\""

// writeEventsView emits the union view over every archived partition.
//
// The projected column list is derived from archive.BinlogEventColumns — the
// same slice the archiver writes with — so a column added or removed there
// changes this output and breaks the golden test, rather than leaving the
// generated schema quietly behind the files it describes.
// liveAttachAlias is the DuckDB catalog name the index is attached under. It is
// deliberately not "index": that is close enough to a reserved word in enough
// dialects that an operator pasting these views elsewhere hits an avoidable
// parse error, and a distinctive name makes the hot leg obvious in a plan.
const liveAttachAlias = "bintrail_live"

// eventsViewName is the one fixed view name in the output; every other name is
// derived from a baseline table. Named so the filter and the generator agree on
// its spelling.
const eventsViewName = "events"

// liveSecretName is the DuckDB secret the ATTACH reads credentials from.
const liveSecretName = "bintrail_index"

// writeLivePreamble emits the mysql extension setup for the hot leg.
//
// The password slot is left EMPTY on purpose. Everything else here (host, port,
// database, user) is configuration that a reader on another machine genuinely
// needs, but this file is meant to be shared and its header says it carries no
// credentials — so the one field that is a credential is the one the operator
// fills in their own session. Same stance as the S3 preamble, which reaches for
// a credential chain rather than writing keys into the file; MySQL has no such
// chain, so the slot is explicit instead.
func writeLivePreamble(b *strings.Builder, in Input) {
	li := in.LiveIndex
	b.WriteString("-- Live index setup, for the hot leg of the events view.\n")
	b.WriteString("-- FILL IN THE PASSWORD BELOW before running: this file is shareable and\n")
	b.WriteString("-- carries none. Everything else is the index location, which is not secret.\n")
	b.WriteString("-- Read-only: nothing in this file writes, and the ATTACH enforces it.\n")
	b.WriteString("INSTALL mysql; LOAD mysql;\n")
	// icu is declared for the same reason mysql and httpfs are: this file runs
	// in a DuckDB nobody here controls, and it must not depend on an extension
	// that merely happens to be loaded. The index leg reads event_timestamp
	// AT TIME ZONE 'UTC', which is ICU's. Where ICU is built in, both
	// statements are a no-op that reports it already installed.
	b.WriteString("INSTALL icu; LOAD icu;\n")
	fmt.Fprintf(b, "CREATE OR REPLACE SECRET %s (\n", quoteIdent(in.liveSecret()))
	b.WriteString("    TYPE mysql,\n")
	fmt.Fprintf(b, "    HOST %s,\n", sqlString(li.Host))
	fmt.Fprintf(b, "    PORT %d,\n", li.Port)
	fmt.Fprintf(b, "    DATABASE %s,\n", sqlString(li.Database))
	fmt.Fprintf(b, "    USER %s,\n", sqlString(li.User))
	b.WriteString("    PASSWORD ''  -- <- your index password\n")
	b.WriteString(");\n")
	// Normalized ONCE for both predicates. A DNS root-anchored form
	// ("localhost.", from a DSN the driver resolves the same as "localhost")
	// used to reach the single-label branch, because only that predicate
	// trimmed the trailing dot: the reader was told their host resolves in one
	// network and nowhere else, about a name that resolves everywhere to the
	// wrong index. The two branches must classify the same string.
	host := strings.TrimSuffix(li.Host, ".")
	if isLoopbackHost(host) {
		// Observed: the host IS a loopback address. NOT stated: why it is one
		// (an omitted address in the DSN, an SSH tunnel, a sidecar). The file
		// says what it can see, and what that costs a reader elsewhere.
		b.WriteString("-- HOST above is a loopback address, which names only the machine this file\n")
		b.WriteString("-- was generated on. Run this file somewhere else and the ATTACH resolves to\n")
		b.WriteString("-- whatever that machine runs on the same port. That may answer, with\n")
		b.WriteString("-- entirely plausible rows from a different index. Change HOST to a name that\n")
		b.WriteString("-- resolves from where you run this.\n")
	} else if isSingleLabelHost(host) {
		// Observed: the host is a bare name with no domain. NOT stated: why
		// (a Docker Compose service, a Kubernetes service, a /etc/hosts entry,
		// a search-domain suffix that happens to be configured here). Each of
		// those resolves inside one network and nowhere else, and this file is
		// built to be carried out of it.
		//
		// A separate branch from the loopback one rather than a widened
		// predicate: loopback resolves everywhere and silently answers with the
		// WRONG index, while this one usually fails to resolve at all. The
		// costs differ, so the sentences do.
		b.WriteString("-- HOST above is a bare name with no domain, which usually resolves only\n")
		b.WriteString("-- inside the network this file was generated in — a Docker Compose or\n")
		b.WriteString("-- Kubernetes service name resolves for containers on that network and for\n")
		b.WriteString("-- nothing outside it. Run this file elsewhere and the ATTACH below fails\n")
		b.WriteString("-- with an unknown-host error. Change HOST to an address that resolves\n")
		b.WriteString("-- from where you run this, or open a tunnel to it first.\n")
	}
	writeLiveCaptureNote(b, in)
	fmt.Fprintf(b, "ATTACH '' AS %s (TYPE mysql, SECRET %s, READ_ONLY);\n\n",
		quoteIdent(in.liveAlias()), quoteIdent(in.liveSecret()))
}

// writeLiveCaptureNote says WHOSE server the hot leg reads, next to the ATTACH
// that opens it.
//
// The two legs are not two halves of one thing (#1483). The cold leg opens
// Parquet files on disk or in an object store, which competes with nothing; this
// one opens a connection to the index a running bintrail is writing captured
// events into. In the run that prompted this, an analytical query scanned a 15M
// row live binlog_events and capture on that server stopped minutes later, and
// the person writing the query had no signal that this was a possibility.
//
// The consequence is worded from what the code does, not from that run: #1482
// tagged the batch-INSERT deadline with indexer.ErrWriteDeadline, and
// consoleapp/mainstream.go is the ONLY place that re-arms on it. So
// `bintrail-console watch` restarts and replays from its checkpoint, while
// every standalone capture process ends the run: `bintrail stream`
// (cliapp/stream.go, a bare streamrun.One), `bintrail up` (cliapp/up.go, which
// delegates to the same runStream) and `bintrail-pg stream`
// (cmd/bintrail-pg/stream.go, a bare pgstreamrun.One whose flush writes through
// this same indexer). The note names the CLASS rather than one member, because
// an `up` operator handed a sentence about `stream` reads themselves out of it.
//
// And the standalone case has no "while": the process exits and stays exited
// until something outside it restarts it, which is the 41-minute outage
// consoleapp/mainstream.go's own comment records. Wording it as capture
// "falling behind while that happens" described a dip, not a stop.
func writeLiveCaptureNote(b *strings.Builder, in Input) {
	b.WriteString("-- SHARED WITH CAPTURE: this attaches the index bintrail writes captured\n")
	b.WriteString("-- events into, so a query over the events view reads the server capture is\n")
	b.WriteString("-- writing to. The view cannot push your filter down to it (see COST below),\n")
	b.WriteString("-- so every query is a full scan of binlog_events, and a big one competes with\n")
	b.WriteString("-- capture for that server's disk and buffer pool. One measured run: an\n")
	b.WriteString("-- analytical query over a 15 million row binlog_events, and capture on that\n")
	b.WriteString("-- server stopped minutes later. An index write that runs past its timeout\n")
	b.WriteString("-- ends the run in a standalone capture process (`bintrail stream`, `bintrail\n")
	b.WriteString("-- up`, `bintrail-pg stream`), which then stays down until something restarts\n")
	b.WriteString("-- it; `bintrail-console watch` restarts from its last checkpoint instead.\n")
	b.WriteString("-- Capture is behind either way.\n")
	// The remedy is the COST note's, not "filter the view": this same block has
	// just said a filter does not reach the index, so advising one would
	// contradict the sentence above it and send the reader to the one thing
	// that cannot help.
	// The catalog this file attached, by the name it attached it under: with a
	// schema that name is the server's, and the fixed one would send the reader
	// to whichever index another server's file attached.
	fmt.Fprintf(b, "-- Two ways to keep it off capture: query `%s`.\"binlog_events\"\n", commentSafe(in.liveAlias()))
	b.WriteString("-- directly with your own WHERE, which does reach the index, or point HOST\n")
	b.WriteString("-- above at a read replica, at the cost of that replica's own lag on top of\n")
	b.WriteString("-- capture lag.\n")
}

// isLoopbackHost reports whether the generated ATTACH points at the generating
// machine itself. "localhost" is included by name: it is not an IP literal, but
// it resolves to the loopback everywhere it resolves at all.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	// An empty host reaches the driver as localhost (a DSN like `tcp(:3306)`),
	// so it is a loopback for the reader's purposes and gets the loopback
	// warning rather than falling through to no warning at all.
	if host == "" {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// isSingleLabelHost reports whether the generated ATTACH names a host with no
// domain part: `index-mysql`, not `index.example.com` and not an address.
//
// Callers must ask isLoopbackHost FIRST — `localhost` is single-label too, and
// it has its own warning because it fails in the opposite way (it resolves, and
// answers with the wrong index).
//
// An IP literal is not single-label whatever it looks like, so it is excluded
// by parse rather than by counting dots: an IPv6 address has no dots at all,
// and a bracketed one is still an address.
func isSingleLabelHost(host string) bool {
	h := strings.TrimSuffix(strings.Trim(host, "[]"), ".")
	if h == "" || net.ParseIP(h) != nil {
		return false
	}
	return !strings.Contains(h, ".")
}

// writeAttachDegradeNote states what a reader is left holding when the ATTACH
// above this view fails, which is the whole point of the ordering (#1536) and
// the one thing that reader cannot work out for themselves — their session
// either died or is showing them one error and no view.
//
// stateSurvives says whether any state view was actually defined above the
// ATTACH. It has to be asked rather than assumed: a file generated with archive
// sources, an index, and no --baseline-dir defines none, and telling that
// reader their snapshots are safe would send them looking for views that were
// never written.
//
// coldLegAvailable says whether regenerating without the live index would still
// produce an events view. With no archive source it would not, so no remedy is
// offered instead of one that yields an empty file.
func writeAttachDegradeNote(b *strings.Builder, stateSurvives, coldLegAvailable bool) {
	b.WriteString("--\n")
	b.WriteString("-- Defined AFTER the ATTACH above, so an index this machine cannot reach\n")
	if stateSurvives {
		b.WriteString("-- leaves this view undefined and the table views above already created.\n")
		b.WriteString("-- Keeping them takes a session that outlives the error: `.read` this file\n")
		b.WriteString("-- from an open DuckDB, or run `duckdb -init <this file> your.db` and then\n")
		b.WriteString("-- reopen your.db. A bare `duckdb -init <this file>` exits on the error and\n")
		b.WriteString("-- the in-memory database goes with it, so nothing is left.\n")
	} else {
		b.WriteString("-- leaves you with no view at all: this file defines no table view either\n")
		b.WriteString("-- (it names no baseline snapshot), so there is nothing here to fall back\n")
		b.WriteString("-- on. Point the generator at a baseline location to get one.\n")
	}
	if coldLegAvailable {
		b.WriteString("-- Regenerating WITHOUT the live index gives an events view over the\n")
		b.WriteString("-- archives alone, which needs nothing from the index.\n")
	}
	b.WriteString("--\n")
	b.WriteString("-- It is deliberately not ALSO defined over the archives alone beforehand:\n")
	b.WriteString("-- union_by_name opens one Parquet footer per archived file at CREATE VIEW\n")
	b.WriteString("-- time, so a second definition pays that bind again in every generated\n")
	b.WriteString("-- file, whether or not the index turns out to be reachable.\n")
}

// writeEventsView returns whether it emitted a view definition (as opposed to
// nothing, or a comment explaining why there is none). It is called ONCE per
// rendered file — see Generate for why the view is never redefined.
//
// stateSurvives is Generate's answer for writeAttachDegradeNote; GenerateViews
// emits no ATTACH and passes false.
func writeEventsView(b *strings.Builder, in Input, stateSurvives bool) bool {
	// Not wanted: emit NOTHING, comments included. A filtered render is executed
	// by its caller, and a script of only comments is an error there.
	if !in.OnlyViews.wants(eventsViewName) {
		return false
	}
	// The in-snapshot file (#1583): the change log is a different tier, and
	// this producer never looked at the registry that lists it, so neither of
	// the skip sentences below may be borrowed — both name archive_state.
	if in.SnapshotScoped {
		b.WriteString("-- events: not part of this file.\n")
		b.WriteString("--\n")
		b.WriteString("-- This file describes the snapshot it sits in. The archived change log is a\n")
		b.WriteString("-- different tier; `bintrail views` (or the DuckDB schema download in the\n")
		b.WriteString("-- web interface) writes the file that reads both.\n\n")
		return false
	}
	// Left out on purpose, which is a DIFFERENT fact from the skip branches
	// below and must not borrow their wording: "no archive sources are
	// registered" would send an operator to check a registry that is fine.
	// A comment, not silence, because the reader is looking at a file with no
	// events view in it and the file is the only thing that can tell them why.
	//
	// definesEvents is asked HERE, not only below: with no archive source there
	// would be no view to define anyway, and claiming a cost ("one footer per
	// archived file") plus a remedy ("--include-events") for a layout with no
	// archived files is advice that regenerates the same file. That shape falls
	// through to the skip branch, which states the real reason.
	if in.OmitEvents && in.definesEvents() {
		b.WriteString("-- events: not included in this file.\n")
		b.WriteString("--\n")
		b.WriteString("-- Defining it opens one Parquet footer per archived file before it returns\n")
		b.WriteString("-- a row, so it is left out unless asked for. Add it with `bintrail views\n")
		b.WriteString("-- --include-events`, or the matching box in the web interface.\n\n")
		return false
	}
	// Whether the view EXISTS is definesEvents' question, asked below. These two
	// are the wording inputs: which legs it has decides what the comment says,
	// and a failed discovery leaves no usable archive list whatever
	// ArchiveSources holds, so it decides the cold leg here too.
	live := in.LiveIndex != nil
	cold := !in.ArchiveDiscoveryFailed && len(in.ArchiveSources) > 0

	switch {
	case live && !cold:
		b.WriteString("-- events: every binlog event the index still holds.\n")
	case live:
		b.WriteString("-- events: every binlog event, from the archives and from the index.\n")
	default:
		b.WriteString("-- events: every archived binlog event, across all archive sources.\n")
	}

	if !in.definesEvents() {
		if in.ArchiveDiscoveryFailed {
			// The header already names the failure; the body must not
			// contradict it with a cause nobody verified.
			b.WriteString("-- (skipped: archive_state could not be read; see the header)\n\n")
		} else {
			b.WriteString("-- (skipped: no archive sources are registered in archive_state)\n\n")
		}
		return false
	}

	if cold {
		b.WriteString("--\n")
		if len(in.ArchiveGroups) > 0 {
			fmt.Fprintf(b, "-- The archives are read in %d group(s), one per column set. Archives written\n", len(in.ArchiveGroups))
			b.WriteString("-- before a column existed simply lack it, so that column is selected as NULL\n")
			b.WriteString("-- for the group that lacks it. Files inside a group share a column set, which\n")
			b.WriteString("-- is why each read_parquet can say union_by_name = false: with it on, DuckDB\n")
			b.WriteString("-- opens EVERY file's footer to unify the schema, on every statement, and the\n")
			b.WriteString("-- wait grows with the archive. Grouping makes that one footer per group.\n")
			b.WriteString("--\n")
			b.WriteString("-- The file list is FIXED, and it comes from archive_state. Two consequences,\n")
			b.WriteString("-- both worth knowing before you save this file:\n")
			b.WriteString("--   - partitions archived after this was generated are not read. Regenerate.\n")
			b.WriteString("--   - a file under one of these roots with no archive_state row is not read.\n")
			b.WriteString("-- `bintrail archive reconcile` exits non-zero on both kinds of drift; it\n")
			b.WriteString("-- reports counts per partition, not file paths.\n")
		} else {
			b.WriteString("-- union_by_name is required, not cosmetic: archives written before a column\n")
			b.WriteString("-- existed simply lack it, and those files must read back with NULLs rather\n")
			b.WriteString("-- than failing the whole scan. A column absent from EVERY archived file is\n")
			b.WriteString("-- still an error here: drop it from the SELECT if you hit that on an old\n")
			b.WriteString("-- archive. (The grouped form this file is not using pads it with NULL.)\n")
			b.WriteString("--\n")
			b.WriteString("-- COST: union_by_name makes DuckDB open one Parquet footer per archived file\n")
			b.WriteString("-- to unify the schema, and a view re-binds on every statement, so the wait\n")
			b.WriteString("-- before the first row grows with the archive.\n")
			if in.UngroupedPartitions > 0 {
				fmt.Fprintf(b, "-- %d archived partition(s) cannot be grouped by schema: no recorded column\n", in.UngroupedPartitions)
				b.WriteString("-- set, or a registered file that is not on disk. Recording the set reads\n")
				b.WriteString("-- each footer once, offline:\n")
				if in.NeedsS3() {
					// --deep is not optional on S3: without it the scan never
					// opens a remote footer, so the repair finds nothing to
					// record and the wait stays exactly as it is.
					b.WriteString("--   bintrail archive reconcile --index-dsn ... --archive-s3 ... --deep --repair\n")
					b.WriteString("-- `--deep` is what reads the footers over S3; without it the repair records\n")
					b.WriteString("-- nothing and this note comes back unchanged.\n")
				} else {
					b.WriteString("--   bintrail archive reconcile --index-dsn ... --archive-dir ... --repair\n")
				}
				b.WriteString("-- Regenerating this file afterwards emits one read_parquet per column set,\n")
				b.WriteString("-- which binds one footer per group instead of one per file.\n")
			}
		}
	}

	switch {
	case cold && live:
		b.WriteString("--\n")
		b.WriteString("-- Two legs: the Parquet for everything rotation has archived, the index for\n")
		b.WriteString("-- events it has not. A partition that has been archived but not yet dropped\n")
		b.WriteString("-- exists on BOTH sides, so the index leg excludes any event_id the archives\n")
		b.WriteString("-- already returned.\n")
		b.WriteString("--\n")
		b.WriteString("-- The ARCHIVES win that overlap, which is the one place this differs from\n")
		b.WriteString("-- bintrail's own merge in Go. There the two copies of an event carry the same\n")
		b.WriteString("-- fields and the winner is immaterial; here they do not. An archived row\n")
		b.WriteString("-- knows its bintrail_id, event_date and event_hour from its path, and an\n")
		b.WriteString("-- index row has to derive or forgo them. Letting the index win would\n")
		b.WriteString("-- replace a known source with NULL for every event in the overlap, and a\n")
		b.WriteString("-- WHERE bintrail_id = ... would then miss rows the archives hold.\n")
		writeAttachDegradeNote(b, stateSurvives, true)
		writeLiveCostNote(b, in, true)
		fmt.Fprintf(b, "CREATE OR REPLACE VIEW %s AS\n", in.viewRef(eventsViewName))
		var body strings.Builder
		body.WriteString("  WITH cold AS (\n")
		writeColdSide(&body, in, "    ")
		body.WriteString("\n  ), hot AS (\n")
		writeEventSelect(&body, in, true, nil, "    ")
		body.WriteString("\n  )\n")
		body.WriteString("  SELECT * FROM cold\n")
		body.WriteString("  UNION ALL BY NAME\n")
		body.WriteString("  SELECT * FROM hot\n")
		body.WriteString("   WHERE NOT EXISTS (SELECT 1 FROM cold WHERE cold.event_id = hot.event_id);\n")
		b.WriteString(hideEvents(body.String(), in.Hidden, in.ExcludeEventColumns))
		b.WriteString("\n")
	case live:
		b.WriteString("--\n")
		// "No archive source in this file", not "nothing has been archived":
		// this branch is also where a registry that could not be READ lands,
		// and the header is the one place that already distinguishes the two.
		b.WriteString("-- The index alone: this file names no archive source to read from, and the\n")
		b.WriteString("-- header above says why. It covers whatever the index still holds, and\n")
		b.WriteString("-- rotation dropping a partition removes those events from it. Archive and\n")
		b.WriteString("-- take a baseline before that matters, then regenerate this file.\n")
		// No cold leg to fall back to: the index IS the only source this file
		// names, so regenerating without it would define no events view at all.
		writeAttachDegradeNote(b, stateSurvives, false)
		writeLiveCostNote(b, in, false)
		fmt.Fprintf(b, "CREATE OR REPLACE VIEW %s AS\n", in.viewRef(eventsViewName))
		var body strings.Builder
		writeEventSelect(&body, in, true, nil, "  ")
		body.WriteString(";\n")
		b.WriteString(hideEvents(body.String(), in.Hidden, in.ExcludeEventColumns))
		b.WriteString("\n")
	default:
		b.WriteString("--\n")
		b.WriteString("-- SCOPE: these are the ARCHIVED events only. Partitions rotation has not\n")
		b.WriteString("-- archived yet exist solely in the index, so the most recent window is\n")
		b.WriteString("-- absent here and reads as if nothing happened.\n")
		if in.LiveLegUnavailable {
			b.WriteString("-- This download covers the archives; it has no way to reach the index.\n")
			b.WriteString("-- To add a leg over the index, run `bintrail views --index-dsn ...\n")
			b.WriteString("-- --include-live` from a host that can connect to it.\n")
		} else if in.LiveLegHowTo != "" {
			// The producer's own route. Rendered verbatim as one comment line
			// so this package states no route it cannot see (a page's control
			// is not something the generator can know about).
			b.WriteString("-- " + commentSafe(in.LiveLegHowTo) + "\n")
		} else {
			b.WriteString("-- Add a leg over the index by regenerating with --include-live:\n")
			b.WriteString("--   bintrail views --index-dsn ... --include-live\n")
		}
		fmt.Fprintf(b, "CREATE OR REPLACE VIEW %s AS\n", in.viewRef(eventsViewName))
		var body strings.Builder
		writeColdSide(&body, in, "  ")
		body.WriteString(";\n")
		b.WriteString(hideEvents(body.String(), in.Hidden, in.ExcludeEventColumns))
		b.WriteString("\n")
	}
	return true
}

// writeLiveCostNote states what a query against the two-leg view actually
// reads, because the operator otherwise measures it and blames the view.
//
// Measured, not assumed: event_date and event_hour are DERIVED on the index leg
// (the index has no partition path), so a predicate on them is evaluated above
// that scan and cannot become a partition filter the way it does on Parquet.
func writeLiveCostNote(b *strings.Builder, in Input, withCold bool) {
	b.WriteString("--\n")
	b.WriteString("-- COST: a filter on this view does not become a filter on the index. The\n")
	b.WriteString("-- index leg derives event_date and event_hour from event_timestamp, so a\n")
	b.WriteString("-- predicate on them is applied after the rows are read")
	if withCold {
		b.WriteString(", and the anti-join\n-- needs every archived event_id regardless of what the query asked for")
	}
	b.WriteString(".\n")
	b.WriteString("-- Every query therefore streams the whole live binlog_events (row_before,\n")
	b.WriteString("-- row_after and query_text included)")
	if withCold {
		b.WriteString(", and the archive scan behind the\n-- anti-join is not pruned by your filter either")
	}
	b.WriteString(".\n")
	fmt.Fprintf(b, "-- For a narrow read of recent events, query %s.\"binlog_events\" directly\n",
		commentSafe(quoteIdent(in.liveAlias())))
	b.WriteString("-- with your own WHERE: that one does reach the index, which is indexed on\n")
	b.WriteString("-- event_timestamp and on schema_name/table_name.\n")
}

// writeColdSide renders the archive half of the events view: one SELECT over
// the whole globbed layout, or — when the column sets are recorded — one per
// group, joined by UNION ALL BY NAME.
//
// BY NAME, not positional: the groups pad different columns, so their projected
// order is the same only because both walk archive.BinlogEventColumns. Relying
// on that would make a future reordering of that list silently misalign two
// groups' columns instead of failing, and a UNION that misaligns is a wrong
// answer, not an error.
func writeColdSide(b *strings.Builder, in Input, indent string) {
	if len(in.ArchiveGroups) == 0 {
		writeEventSelect(b, in, false, nil, indent)
		return
	}
	for i := range in.ArchiveGroups {
		if i > 0 {
			b.WriteString("\n" + indent + "UNION ALL BY NAME\n")
		}
		writeEventSelect(b, in, false, &in.ArchiveGroups[i], indent)
	}
}

// writeEventSelect renders one leg of the events view. Both legs go through
// here so the derived columns (the event_type label, commit_time) cannot drift
// between them: two hand-written copies of one projection is how a UNION starts
// reporting different things for the same event depending on its age.
func writeEventSelect(b *strings.Builder, in Input, live bool, group *ArchiveGroup, indent string) {
	exclude := make(map[string]bool, len(in.ExcludeEventColumns))
	for _, c := range in.ExcludeEventColumns {
		exclude[strings.ToLower(c)] = true
	}
	b.WriteString(indent + "SELECT\n")
	col := indent + "  "

	// The three hive_partitioning columns. The cold leg gets them synthesized
	// by DuckDB from the path; the hot leg has to produce them itself, because
	// live binlog_events carries no source column and no partition path.
	if live {
		id, note := liveSourceID(in)
		if id != "" {
			fmt.Fprintf(b, "%s%s AS \"bintrail_id\",\n", col, sqlString(id))
		} else {
			fmt.Fprintf(b, "%sNULL AS \"bintrail_id\", %s\n", col, note)
		}
		// Derived so the hot leg filters on the same predicates as the cold
		// one. These mirror the Hive path rotation writes, which is UTC.
		//
		// Run on the NAIVE column, before the UTC cast below: the index stores
		// DATETIME in UTC and rotation names the path from that same value, so
		// these strftimes agree with the archives exactly as they stand. The
		// CAST to DATE is what keeps event_date a DATE in the union — DuckDB
		// types the archives' hive column DATE and strftime returns VARCHAR, and
		// the widened VARCHAR silently breaks date_trunc, `- INTERVAL 1 DAY` and
		// any comparison against current_date on the SAME file regenerated with
		// this flag. event_hour needs no cast: the hive column reads back
		// VARCHAR ('03'), which is what strftime already produces.
		b.WriteString(col + "CAST(strftime(\"event_timestamp\", '%Y-%m-%d') AS DATE) AS \"event_date\",\n")
		b.WriteString(col + "strftime(\"event_timestamp\", '%H') AS \"event_hour\",\n")
	} else {
		b.WriteString(col + "\"bintrail_id\", \"event_date\", \"event_hour\",\n")
	}

	has := legColumnSet(in, live, group)
	for _, c := range archive.BinlogEventColumns {
		if exclude[strings.ToLower(c.Name)] {
			continue
		}
		if has != nil && !has[strings.ToLower(c.Name)] {
			// The leg's own union_by_name, written out. On the HOT leg the
			// index does not have the column (it was migrated to an older
			// point than this build's schema); naming it would fail the whole
			// file with a binder error and define no view at all. On a COLD
			// GROUP the archived files in it were written before the column
			// existed, which is precisely what union_by_name used to paper
			// over for the whole layout at the cost of a footer read per file.
			// Either way it reads back NULL.
			writeMissingColumn(b, col, c.Name, missingReason(live))
			continue
		}
		switch c.Name {
		case "event_id":
			// Cast on BOTH legs. The index column is BIGINT UNSIGNED and the
			// Parquet one is signed, and DuckDB reconciles that pair by
			// widening the union to HUGEINT — a 128-bit surprise in every
			// downstream join for a value that never leaves BIGINT range.
			b.WriteString(col + "CAST(\"event_id\" AS BIGINT) AS \"event_id\",\n")
		case "event_timestamp":
			if live {
				// The one cast that decides whether this view answers the
				// question it was asked. DuckDB reads the archives' Parquet
				// timestamp as TIMESTAMP WITH TIME ZONE and the index's
				// DATETIME as a naive TIMESTAMP; UNION reconciles that pair by
				// interpreting the naive value in the READER's session
				// timezone. The index stores UTC, so on any non-UTC session
				// every hot row lands off by that offset — the same event
				// returning two different instants depending on which leg
				// served it, and a UTC range filter returning nothing for
				// events that are in it. Correct on a UTC box, which is how it
				// goes unnoticed.
				b.WriteString(col + "\"event_timestamp\" AT TIME ZONE 'UTC' AS \"event_timestamp\",\n")
			} else {
				b.WriteString(col + "\"event_timestamp\",\n")
			}
		case "event_type":
			// INTEGER, not the narrower TINYINT the index stores it in: the
			// archives read back INTEGER, so this is also the type the
			// archives-only file has always produced. A narrowing cast would
			// make an unknown future event type fail the whole query, which
			// contradicts the ELSE branch below, whose entire purpose is that
			// such a code shows up as an unfamiliar value instead.
			b.WriteString(col + "CAST(\"event_type\" AS INTEGER) AS \"event_type_code\",\n")
			b.WriteString(col + eventTypeCase + ",\n")
		case "schema_version":
			b.WriteString(col + "CAST(\"schema_version\" AS INTEGER) AS \"schema_version\",\n")
		case "commit_ts_us":
			b.WriteString(col + "\"commit_ts_us\",\n")
			// Stored as epoch MICROSECONDS (#18); make the usable form the one
			// that reads like a timestamp next to event_timestamp.
			// The CAST is load-bearing: commit_ts_us is UNSIGNED (UBIGINT in the
			// Parquet schema) and make_timestamp only binds BIGINT, so the
			// uncast form is a binder error that would reach the operator's
			// DuckDB, not ours. Epoch microseconds stay far below 2^63 (year
			// 294247), so the narrowing cannot lose a real value.
			b.WriteString(col + "CASE WHEN \"commit_ts_us\" IS NULL THEN NULL\n")
			instant := ""
			if in.NonUTCSession {
				instant = " AT TIME ZONE 'UTC'"
			}
			b.WriteString(col + "     ELSE make_timestamp(CAST(\"commit_ts_us\" AS BIGINT))" + instant + " END AS \"commit_time\",\n")
		default:
			fmt.Fprintf(b, "%s%s,\n", col, quoteIdent(c.Name))
		}
	}
	trimTrailingComma(b)

	if live {
		// Only the columns above: live binlog_events also has pk_hash, a
		// generated column the archives do not carry, and selecting it would
		// give the two legs different shapes.
		fmt.Fprintf(b, "\n%sFROM %s.\"binlog_events\"", indent, quoteIdent(in.liveAlias()))
		return
	}
	paths := make([]string, 0, len(in.ArchiveSources))
	if group != nil {
		paths = append(paths, group.Files...)
	} else {
		for _, src := range in.ArchiveSources {
			paths = append(paths, archiveGlob(src))
		}
	}
	b.WriteString("\n" + indent + "FROM read_parquet(\n")
	b.WriteString(indent + "  [\n")
	for i, p := range paths {
		sep := ","
		if i == len(paths)-1 {
			sep = ""
		}
		fmt.Fprintf(b, "%s    %s%s\n", indent, sqlString(p), sep)
	}
	b.WriteString(indent + "  ],\n")
	b.WriteString(indent + "  hive_partitioning = true,\n")
	// The whole point of a group: its files share a column set, so there is
	// nothing to unify and DuckDB binds ONE footer for the list instead of
	// opening every one of them. hive_partitioning still reads bintrail_id,
	// event_date and event_hour off these explicit paths, and a filter on them
	// still prunes files, exactly as it does over a glob.
	if group != nil {
		b.WriteString(indent + "  union_by_name = false\n")
	} else {
		b.WriteString(indent + "  union_by_name = true\n")
	}
	b.WriteString(indent + ")")
}

// liveSourceID decides what the hot leg may claim about its rows' source, and
// when it may claim nothing, the end-of-line comment that says WHY — stating
// only what was observed, never a cause nobody established.
//
// It returns ("", note) far more often than it returns an id. That is the
// point: one sentence about several sources used to cover a file-mode index
// (which registers none and serves exactly one), an index too old to have the
// table, an account without SELECT on it, and a dropped connection.
func liveSourceID(in Input) (id, note string) {
	li := in.LiveIndex
	if li.BintrailID == "" {
		switch li.Attribution {
		case AttributionMultiSource:
			return "", "-- more than one source is registered in this index, and an index row carries none of its own"
		case AttributionUnregistered:
			return "", "-- this index registers no source id, so there is none to attribute an index row to"
		default:
			return "", "-- the index's registered sources could not be read, so these rows are left unattributed"
		}
	}
	// Cross-check against the identity the COLD leg will actually carry. The
	// two come from unrelated places — this one from bintrail_servers, the
	// other from the `bintrail_id=` path segment, which `rotate` takes verbatim
	// from --bintrail-id and never validates against the registry. When they
	// disagree, one source appears in the view as two servers and a
	// WHERE bintrail_id = ... returns half its rows, so assert neither.
	archived := archiveIDs(in.ArchiveSources)
	if len(archived) > 0 && !slices.Contains(archived, li.BintrailID) {
		return "", fmt.Sprintf(
			"-- the index reports source %s, these archives are written under %s: unattributed rather than assert either",
			commentSafe(li.BintrailID), commentSafe(strings.Join(archived, ", ")))
	}
	return li.BintrailID, ""
}

// archiveIDs pulls the `bintrail_id=<id>` identity out of each archive base
// path — the same segment archive.ParseArchivePath reads back, and the only
// place the cold leg's bintrail_id comes from.
func archiveIDs(sources []string) []string {
	var ids []string
	for _, s := range sources {
		const marker = "bintrail_id="
		i := strings.LastIndex(s, marker)
		if i < 0 {
			continue
		}
		id := strings.TrimRight(s[i+len(marker):], "/")
		if id = strings.SplitN(id, "/", 2)[0]; id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// commentSafe keeps interpolated text inside the SQL comment it is written in.
// A bintrail_id is an operator-chosen string on the archive side, and a newline
// in one would end the comment and make everything after it statement text.
func commentSafe(s string) string {
	return strings.NewReplacer("\n", " ", "\r", " ").Replace(s)
}

// legColumnSet returns the lookup for which columns THIS leg may name, or nil
// when every column is nameable: a producer that observed no column set, and
// the globbed cold leg, whose union_by_name still handles its own absences.
//
// A cold GROUP always has one, even when it holds every column: the set is what
// the group was formed on, so trusting it is not an extra assumption, and a
// group that named a column its files lack would fail the whole view with a
// binder error — the failure union_by_name = false trades away.
func legColumnSet(in Input, live bool, group *ArchiveGroup) map[string]bool {
	var names []string
	switch {
	case group != nil:
		names = group.Columns
	case live:
		names = in.LiveIndex.TableColumns
	}
	if len(names) == 0 {
		return nil
	}
	has := make(map[string]bool, len(names))
	for _, c := range names {
		has[strings.ToLower(c)] = true
	}
	return has
}

// missingReason is the end-of-line comment a NULL placeholder carries, naming
// the leg it is missing FROM. Two legs put a NULL in the same output column for
// unrelated reasons, and a reader deciding whether to re-archive or re-migrate
// needs to know which one they are looking at.
func missingReason(live bool) string {
	if live {
		return " -- not a column of this index's binlog_events\n"
	}
	return " -- not a column of the archives in this group\n"
}

// writeMissingColumn emits the NULL placeholders for one column this leg does
// not have. It follows the projection's own shape: the two columns that render
// as two outputs must produce two NULLs, or the legs stop lining up.
func writeMissingColumn(b *strings.Builder, col, name, why string) {
	switch name {
	case "event_type":
		b.WriteString(col + "NULL AS \"event_type_code\"," + why)
		b.WriteString(col + "NULL AS \"event_type\",\n")
	case "commit_ts_us":
		b.WriteString(col + "NULL AS \"commit_ts_us\"," + why)
		b.WriteString(col + "NULL AS \"commit_time\",\n")
	default:
		fmt.Fprintf(b, "%sNULL AS %s,%s", col, quoteIdent(name), why)
	}
}

// archiveGlob turns an archive base path (…/bintrail_id=<id>) into the glob that
// matches every partition file under it — the same three-level Hive layout
// rotation writes and archive.ParseArchivePath reads back.
func archiveGlob(base string) string {
	return strings.TrimRight(base, "/") + "/event_date=*/event_hour=*/*.parquet"
}

// writeStateViews emits one view per table in the newest baseline snapshot, and
// returns whether it emitted any.
func writeStateViews(b *strings.Builder, in Input) bool {
	if in.Follow.follows() {
		// A following view carries no column collation (BinaryText), for two
		// reasons, both about a file that is generated once and then reads
		// snapshots taken later:
		//
		//   - The collation in it is the one the column had when the file was
		//     generated. If the source later makes the column case-insensitive,
		//     the view would go on comparing bytes and return fewer rows than
		//     MySQL, without an error, until someone regenerates the file. The
		//     copy's own session regenerates its views for every snapshot.
		//   - A column retyped away from text fails every query on its table:
		//     DuckDB refuses COLLATE on anything but a VARCHAR ("collations are
		//     only supported for type varchar"), where the decimal cast beside
		//     it still accepts an integer.
		//
		// What this is NOT about: a dropped column breaks the view whether or
		// not it carries a collation (the decimal casts name columns too), and
		// the reader's DuckDB does not always compare bytes (docs/dashboards.md
		// shows how to make it fold like the console). That reader pays for
		// this choice: under a folding default a _bin column folds in a
		// following file, and the documentation says so and how to compare it
		// by bytes. On a copy, so the caller's tables are left as they were.
		tables := make([]BaselineTable, len(in.Baselines))
		copy(tables, in.Baselines)
		//
		// Nor the table's column list (Columns, #2111), for the same kind of
		// reason and a heavier one. A pinned view lists its columns so that
		// SELECT * returns them in the table's order; DuckDB binds that list
		// on every read, so in a file that follows, a column the source drops
		// or renames later would stop EVERY query on its table until the file
		// is generated again, where today only a query naming the column
		// fails. And the list would go stale without an error: a column added
		// AFTER another would be missing from a list that names every column,
		// or, with a star appended for what the list does not name, show up
		// last, in neither MySQL's order nor the file's. A following file
		// keeps the star, returns the columns in the file's order (sorted by
		// name) and says so (writeColumnOrderNote); the copy's own session,
		// which regenerates its views for every snapshot, gets the list.
		for i := range tables {
			tables[i].BinaryText = nil
			tables[i].Columns = nil
			// Nor a PostgreSQL table's casts (#2755): they are written from
			// the types the columns had when the file was generated, and a
			// column whose type changes at the source would then be read
			// through the old one (1.5 through INTEGER is 2, with no error).
			// A following file reads such a table as the text it is.
			tables[i].PGCasts = nil
		}
		in.Baselines = tables
	}
	wanted := selectedStatePlans(in)
	// A filtered render that selected no state view emits NOTHING, comments
	// included, for the reason GenerateViews states: its caller executes this.
	if in.OnlyViews != nil && len(wanted) == 0 {
		return false
	}
	// One view per table, named exactly like the source table, in a schema
	// named exactly like the source schema (#2013).
	shape := "<schema>.<table>"
	if in.Database != "" {
		shape = commentSafe(in.Database) + "." + shape
	}
	switch in.Follow {
	case FollowPointer:
		b.WriteString("-- " + shape + ": each table's full contents as of the snapshot the\n")
		b.WriteString("-- `" + baseline.CurrentLinkName + "` pointer names, which is whichever one completed most recently.\n")
	case FollowNewest:
		if in.NewestPointer != "" {
			b.WriteString("-- " + shape + ": each table's full contents as of the snapshot the\n")
			b.WriteString("-- `" + baseline.NewestPointerName + "` pointer names, chosen when the view is read.\n")
			break
		}
		b.WriteString("-- " + shape + ": each table's full contents as of the newest snapshot\n")
		b.WriteString("-- carrying a `" + baseline.SuccessMarker + "` marker, chosen when the view is read.\n")
	default:
		b.WriteString("-- " + shape + ": each table's full contents as of the baseline snapshot.\n")
	}
	db := ""
	if in.Database != "" {
		db = commentSafe(in.Database) + "."
	}
	fmt.Fprintf(b, "-- Each table keeps its own name: SELECT * FROM %sdemo.prices, and a name DuckDB\n", db)
	fmt.Fprintf(b, "-- cannot read bare is quoted, as in %sdemo.\"order.items\".\n", db)
	if in.Database == "" {
		// DuckDB names a database after its file, and a two-part name whose
		// first part is both a database and a schema is refused as ambiguous.
		// Only the reader knows the file name, so the file can only say it.
		b.WriteString("-- Do not open this in a database file named after one of these schemas:\n")
		b.WriteString("-- in demo.db, demo.prices is ambiguous and the load stops at that view.\n")
	}
	b.WriteString("--\n")
	b.WriteString("-- These are the SNAPSHOT's rows, not the table's current state: changes after\n")
	if in.rendersEvents() {
		fmt.Fprintf(b, "-- the snapshot live in the `%s` view.\n", commentSafe(in.viewLabel(eventsViewName)))
	} else if in.OmitEvents && in.definesEvents() {
		// The view COULD be defined and was left out. Both routes named,
		// because the file is served by two producers and the console reader
		// has no command line to pass a flag on.
		b.WriteString("-- the snapshot are not in this file. `bintrail views --include-events`\n")
		b.WriteString("-- adds the view that holds them, as does the change-log box in the\n")
		b.WriteString("-- web interface.\n")
	} else {
		// There is nothing to define the view FROM (no archive source, or a
		// registry that could not be read). Naming --include-events here would
		// be advice that produces the same file again: the events section
		// states the real reason, and repeating a guess at it would be a
		// second, possibly different, claim about one fact.
		b.WriteString("-- the snapshot are not in this file: it defines no `events` view.\n")
	}
	b.WriteString("-- To materialize a later point in time, use `bintrail reconstruct`. Folding\n")
	b.WriteString("-- the deltas back onto a baseline is what that command does, and it is not\n")
	b.WriteString("-- expressible as a view.\n")
	if len(in.Baselines) == 0 {
		b.WriteString("-- (skipped: no baseline snapshot was discovered)\n\n")
		return false
	}
	writeDecimalNote(b, in)
	writeBinaryCollationNote(b, in)
	writePGCastNote(b, in)
	writeColumnOrderNote(b, in)
	if in.Follow == FollowNewest {
		cached := in.listsOnce() && isS3(in.BaselineSource)
		if cached {
			// OFF while the snapshot is chosen. With the cache on, DuckDB 1.4 and
			// 1.5 answer a second read of _NEWEST in the same session from what
			// they remembered of the first (measured), so re-reading this file
			// would never see a refresh. Turned back on below, once the choice
			// is made, for the snapshot's own files, which never change.
			b.WriteString("-- Off while the newest snapshot is chosen, so reading this file again in the\n")
			b.WriteString("-- same session sees a refresh; back on below for the snapshot's own files.\n")
			b.WriteString("SET enable_http_metadata_cache = false;\n\n")
		}
		writeNewestSnapshotVar(b, in)
		if in.listsOnce() {
			writeSnapshotFilesVar(b, in)
		}
		// The prefetch AFTER the preflight: over a snapshot that lost its
		// tables the preflight names them, and a prefetch run first would
		// put "needs at least one file" in front of that.
		writeSnapshotPreflight(b, in, wanted)
		if cached {
			writeFollowedPrefetch(b, in)
		}
	} else {
		writeSnapshotPreflight(b, in, wanted)
	}

	writeNamingNotes(b, in)
	writeStateSchemas(b, in, wanted)
	for _, p := range wanted {
		t, name := p.table, commentSafe(in.stateLabel(p))
		if p.renamed != "" {
			fmt.Fprintf(b, "-- %s: %s\n", name, commentSafe(p.renamed))
		}
		for _, line := range decimalComments(t, !in.Follow.follows()) {
			fmt.Fprintf(b, "-- %s: %s\n", name, line)
		}
		if line := fileAloneComment(in, t); line != "" {
			fmt.Fprintf(b, "-- %s: %s\n", name, line)
		}
		if !in.Follow.follows() {
			for _, line := range columnOrderComments(t) {
				fmt.Fprintf(b, "-- %s: %s\n", name, line)
			}
		}
		fmt.Fprintf(b, "CREATE OR REPLACE VIEW %s AS\n", in.stateRef(p))
		// Every body variant is written first and wrapped once (#2529), so
		// a hidden column leaves the view whichever way the table is read.
		var body strings.Builder
		writeStateBody(&body, in, t)
		b.WriteString(hideColumns(body.String(), t.HiddenColumns))
	}
	b.WriteString("\n")
	writeSinceMacros(b, in, wanted)
	return len(wanted) > 0
}

// writeStateBody writes one state view's body, ending in ";\n".
func writeStateBody(b *strings.Builder, in Input, t BaselineTable) {
	{
		if body, ok := pgPairStateBody(in, t); ok {
			fmt.Fprintf(b, "  %s;\n", body)
			return
		}
		if t.Tail != nil && !in.Follow.follows() {
			fmt.Fprintf(b, "  %s;\n", tailStateBody(t))
			return
		}
		if in.Follow == FollowNewest {
			writeNewestStateBody(b, in, t)
			return
		}
		if t.Delta || (in.Follow.follows() && chainReady(in, t)) {
			fmt.Fprintf(b, "  %s;\n", deltaStateBody(t, t.Path, sqlString, in.Follow == FollowNone))
			return
		}
		// Only a view that FOLLOWS can meet a snapshot it was not generated
		// against; a pinned one reads the same files forever.
		//
		// The table's file is named through globLiteral here and in every
		// other body (#2235): read_parquet takes a path as a glob, so a
		// table named "or?ers" read the file of "orders" too, and one named
		// "order[st]" read that file INSTEAD of its own.
		guard := ""
		if in.Follow.follows() {
			plain, rng := deltaAppearedPatterns(t.Path)
			guard = "\n  " + deltaAppearedGuard(sqlString(plain), sqlString(rng), t)
		}
		if list := selectList(t); list != "" {
			// The table's columns in the table's order (#2111); the casts
			// and collations stand on their columns in the list.
			fmt.Fprintf(b, "  SELECT %s\n", list)
			fmt.Fprintf(b, "  FROM read_parquet(%s)%s;\n", sqlString(fileGlob(t.Path)), guard)
			return
		}
		if replace := replaceClause(t); replace != "" {
			fmt.Fprintf(b, "  SELECT * REPLACE (%s)\n", replace)
			fmt.Fprintf(b, "  FROM read_parquet(%s)%s;\n", sqlString(fileGlob(t.Path)), guard)
			return
		}
		fmt.Fprintf(b, "  SELECT * FROM read_parquet(%s)%s;\n", sqlString(fileGlob(t.Path)), guard)
	}
}

// newestVar is the session variable holding the snapshot directory every state
// view reads through, under FollowNewest.
//
// ONE variable for the whole file, which is what makes this mechanism cost what
// pinning costs. The obvious shape -- each view scanning every snapshot's copy
// of its table and filtering down to one -- was written, measured and rejected:
// DuckDB binds a view when it is CREATED, so a glob in the view body pays a
// storage listing per view, and that listing grows with the root. Against a real
// S3 root of 24 snapshots it opened a 47-view file in 170s where pinning took
// 31s, and the gap widens with every refresh published.
//
// Resolving once also restores what the `current` pointer gives and the rejected
// shape could not: every view agrees on one snapshot, because there is one value
// to disagree about.
const newestVar = "bintrail_newest_snapshot"

// filesVar is the session variable holding every file of the snapshot newestVar
// names, sorted, from ONE listing taken when the file is read (#2064). The
// state views pick their own files out of it instead of each listing the store
// for its table: over S3 that was two listings per view, one after another, at
// creation and again on every query (36 of them, 18 s of a 49 s load from a
// laptop for 17 tables).
//
// A published snapshot's files do not change (a refresh, a table delta and a
// compaction all publish a NEW directory), so the list is right for as long
// as newestVar names that snapshot. The variable is a struct that records
// which snapshot it listed, and the views use it only while that is still the
// one newestVar names.
const filesVar = "bintrail_snapshot_files"

// filesVarExpr reads filesVar with its type spelled out. An unset variable is
// an untyped NULL, and struct_extract over that is a binder error rather than
// NULL: the cast is what lets a session with no listing (a reopened database
// file, a snapshot named by hand) fall back to the glob instead of failing.
func filesVarExpr(in Input) string {
	return fmt.Sprintf("CAST(getvariable('%s') AS STRUCT(dir VARCHAR, files VARCHAR[]))", in.sessionName(filesVar))
}

// listsOnce reports whether a following file takes one listing of the snapshot
// and reads through it: every FollowNewest file except one whose events view
// reads archives from S3. Over S3 the shape needs DuckDB's HTTP metadata cache
// (named files are otherwise checked with a HEAD each, which is slower than
// the listings it replaces: 35 s against 49 s), and that cache is session-wide
// and wrong for archives, which can be rewritten under one key (#2051).
func (in Input) listsOnce() bool {
	if in.Follow != FollowNewest {
		return false
	}
	if in.rendersEvents() {
		for _, s := range in.ArchiveSources {
			if isS3(s) {
				return false
			}
		}
	}
	return true
}

// newestVarUnsetMsg is what a state view raises when it is read in a session
// that never ran the SET VARIABLE statement above — the persisted-views case:
// lake.db keeps the views, the session variable dies with the session (#1583).
const newestVarUnsetMsg = "bintrail views: this file sets a session variable; " +
	"run its SET VARIABLE statement in this session first"

// missingVar and checkVar carry the preflight below. Two variables rather than
// one expression so the message can NAME the tables it found, and so a clean
// file prints nothing at all.
const (
	missingVar = "bintrail_missing_tables"
	checkVar   = "bintrail_tables_checked"
)

// writeNewestSnapshotVar emits the lookup that picks the snapshot, for a root
// with no `current` pointer to rewrite (#1550).
//
// The CASE is not decoration. With no marker under the root, max() is NULL, and
// a NULL variable reaches read_parquet as "cannot take NULL list as parameter",
// which is true and tells the reader nothing about baselines. Raising here names
// the root and the marker instead, and does it when the FILE IS READ rather than
// at the first query.
func writeNewestSnapshotVar(b *strings.Builder, in Input) {
	root := strings.TrimSuffix(in.BaselineSource, "/")
	if in.NewestPointer != "" {
		writeNewestPointerVar(b, in, root)
		return
	}
	b.WriteString("-- The snapshot every state view below reads through, resolved once, when this\n")
	b.WriteString("-- file is read. Re-run this statement to pick up a refresh without reopening\n")
	b.WriteString("-- the session; every view follows it, so they never disagree about which\n")
	b.WriteString("-- snapshot they are showing.\n")
	fmt.Fprintf(b, "SET VARIABLE %s = (\n", in.sessionName(newestVar))
	b.WriteString("  SELECT CASE WHEN max(file) IS NULL\n")
	fmt.Fprintf(b, "    THEN error(%s)\n", sqlString(
		"bintrail views: no completed snapshot under "+root+"/ (nothing there carries a "+
			baseline.SuccessMarker+" marker). Take or refresh a baseline, then read this file again."))
	fmt.Fprintf(b, "    ELSE max(regexp_replace(file, %s, '')) END\n", sqlString(baseline.SuccessMarker+"$"))
	fmt.Fprintf(b, "  FROM glob(%s));\n\n", sqlString(root+"/*/"+baseline.SuccessMarker))
}

// snapshotNamePattern is the only pointer content the file accepts: the form
// snapshotdir.Name writes, whole. Anything else (a path, two names, the
// colon form) is refused rather than joined onto the root.
const snapshotNamePattern = "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}-[0-9]{2}-[0-9]{2}Z"

// writeNewestPointerVar is writeNewestSnapshotVar for a root whose _NEWEST
// pointer the producer confirmed (#2052): one HEAD and one GET of that object,
// where the glob lists every object under the root and grows with each
// snapshot kept.
//
// The match sits in WHEN and error() in ELSE, never the reverse. A NULL from
// any piece (an empty object, a regexp over NULL) then lands on the refusal
// instead of on a NULL variable, which the dropped-table preflight below would
// let through: it fails open on NULL because it trusts this statement to have
// raised first.
//
// The trimmed characters are spelled with chr() so the newline the publisher
// writes is stripped whatever string-escape mode the reader's session is in;
// the one-argument trim removes spaces only.
func writeNewestPointerVar(b *strings.Builder, in Input, root string) {
	ptr := root + "/" + baseline.NewestPointerName
	name := "trim(content, chr(32) || chr(9) || chr(13) || chr(10))"
	b.WriteString("-- The snapshot every state view below reads through: the one " + baseline.NewestPointerName + " names,\n")
	b.WriteString("-- read once, when this file is read. Each baseline publish moves that pointer,\n")
	if in.listsOnce() {
		// Not "re-run this statement": by the end of the file the HTTP
		// metadata cache is on, and with it on DuckDB answers a second read
		// of the pointer from the first, with no error.
		b.WriteString("-- so reading this whole file again picks up a refresh without reopening the\n")
		b.WriteString("-- session, and every view follows it together. Running this one statement\n")
		b.WriteString("-- again does not: the file ends with a cache on that remembers the pointer.\n")
	} else {
		b.WriteString("-- so re-running this statement picks up a refresh without reopening the\n")
		b.WriteString("-- session, and every view follows it together.\n")
	}
	fmt.Fprintf(b, "SET VARIABLE %s = (\n", in.sessionName(newestVar))
	fmt.Fprintf(b, "  SELECT CASE WHEN regexp_full_match(%s, %s)\n", name, sqlString(snapshotNamePattern))
	fmt.Fprintf(b, "    THEN %s || %s || '/'\n", sqlString(root+"/"), name)
	fmt.Fprintf(b, "    ELSE error(%s) END\n", sqlString(
		"bintrail views: "+ptr+" does not hold a snapshot name. Refresh or re-upload a baseline "+
			"to rewrite it, or generate this file again."))
	fmt.Fprintf(b, "  FROM read_text(%s));\n\n", sqlString(ptr))
}

// writeSnapshotFilesVar lists the chosen snapshot once into filesVar and, over
// S3, turns the HTTP metadata cache on and reads every footer in one parallel
// statement (the #2053 prefetch, with the list taken from the listing instead
// of from generation: a following file meets snapshots it was not generated
// against). Measured from a laptop, 17 tables on DuckDB 1.5: 49 s to 9 s.
//
// COLLATE C on the sort: the posdel read takes its columns from the first file
// in name order (baseline.TableDeltaFollowStateSQL), and that order must be
// bytes whatever the session's default collation is.
func writeSnapshotFilesVar(b *strings.Builder, in Input) {
	newest, files := in.sessionName(newestVar), in.sessionName(filesVar)
	b.WriteString("-- Every file of that snapshot, listed once. The views below pick their own\n")
	b.WriteString("-- files out of this list instead of each asking the store again. To pick up\n")
	b.WriteString("-- a refresh, read this whole file again. A session that has the variable\n")
	b.WriteString("-- above and not this one still reads that snapshot, asking the store each\n")
	b.WriteString("-- time.\n")
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT {'dir': getvariable('%s'), 'files': list(file ORDER BY file COLLATE C)} FROM glob(getvariable('%s') || '**/*'));\n\n", files, newest, newest)
}

// writeFollowedPrefetch turns the HTTP metadata cache on for the chosen
// snapshot's files and reads their footers in one parallel statement.
func writeFollowedPrefetch(b *strings.Builder, in Input) {
	all, read := in.sessionName(prefetchAllVar), in.sessionName(prefetchVar)
	b.WriteString("-- A published snapshot's files never change, so DuckDB need not ask S3 again\n")
	b.WriteString("-- before every query whether each one changed. This setting covers this whole\n")
	b.WriteString("-- DuckDB session, not only these views: if the same session also reads S3\n")
	b.WriteString("-- objects of yours that do change, turn it back off with\n")
	b.WriteString("-- RESET enable_http_metadata_cache;\n")
	b.WriteString("SET enable_http_metadata_cache = true;\n")
	b.WriteString("-- Reads the footer of every file the views below open, all at once (DuckDB\n")
	b.WriteString("-- 1.5 or newer; an older DuckDB reads one here and loads at its usual pace).\n")
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT count(*) = 2 FROM duckdb_settings() WHERE name = 'validate_external_file_cache' OR (name = 'enable_external_file_cache' AND lower(value) = 'true'));\n", all)
	// Each entry through globLiteralSQL, as the views name them (#2235): a
	// function that takes a list takes each entry as a glob.
	parquet := prefetchListSQL(filesVarExpr(in))
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT count(*) FROM parquet_file_metadata(CASE WHEN getvariable('%s') THEN %s ELSE %s[1:1] END));\n\n",
		read, all, parquet, parquet)
}

// prefetchListSQL is the list of files the prefetch reads, as a SQL
// expression over files, the listing of the snapshot: every table file and
// chain file in it, each named through globLiteralSQL. A file with a
// backslash and a pattern character in its path is left out: no pattern
// names it (unnameableFile), its table has no view to read it for, and one
// entry that matches nothing fails the statement, before any view exists.
func prefetchListSQL(files string) string {
	return fmt.Sprintf("[%s FOR f IN struct_extract(%s, 'files') IF regexp_matches(f, %s) AND NOT (contains(f, '\\') AND regexp_matches(f, '[\\[*?{]'))]",
		globLiteralSQL("f"), files, sqlString(`\.parquet$|\.[0-9]{6}(-[0-9]{6})?\.(upserts|posdel)$`))
}

// selectedStatePlans is the state views this render will actually emit: the
// full plan, narrowed by OnlyViews.
//
// One function because two callers ask the same question — the writer, to emit
// them, and checksSnapshot, to decide whether the header may promise the
// dropped-table check. Narrowing the plan in one and re-deriving it in the
// other is how a file would come to advertise a guarantee it does not carry,
// which is the failure this whole PR is about.
func selectedStatePlans(in Input) []statePlan {
	plan := stateViewPlan(in)
	out := make([]statePlan, 0, len(plan))
	for _, p := range plan {
		if p.skip == "" && in.OnlyViews.wants(stateKey(p)) {
			out = append(out, p)
		}
	}
	return out
}

// checksSnapshot reports whether this render will emit the dropped-table check.
//
// It answers by running the writer's own conditions, not by restating them: the
// header's promise and the check's presence have to agree, and two lists of
// conditions maintained apart is how they would stop agreeing.
func (in Input) checksSnapshot() bool {
	if !in.Follow.follows() {
		return false
	}
	wanted := selectedStatePlans(in)
	if len(wanted) == 0 {
		return false
	}
	if _, _, ok := snapshotDirExpr(in); !ok {
		return false
	}
	for _, p := range wanted {
		if p.table.Rel == "" {
			return false
		}
	}
	return true
}

// writeSnapshotPreflight emits one check, ahead of every state view, that the
// tables this file names are still in the snapshot it will read (#1558).
//
// It exists because the alternative is the worst failure this file has. DuckDB
// binds a view when it is CREATED, so a table DROPped at the source takes the
// whole script down at its own statement: the views emitted before it exist, the
// ones after it never do, and against a persistent database what remains is a
// silently partial schema whose size depends on emission order. The error names
// a Parquet path, which reads as a corrupt snapshot rather than as a table
// somebody dropped on purpose.
//
// DuckDB has no tolerant read to lean on: union_by_name, filename and a
// zero-match glob all raise the same way, so "define the other views anyway" is
// not on the table. The choice is between failing confusingly and partially, and
// failing legibly and first. This is the second.
//
// Only for a file that FOLLOWS. A pinned file names a snapshot that already held
// every one of these tables when it was written, so the check would be asking
// whether someone deleted files by hand.
func writeSnapshotPreflight(b *strings.Builder, in Input, wanted []statePlan) {
	dir, globDir, ok := snapshotDirExpr(in)
	if !ok || len(wanted) == 0 {
		return
	}
	rels := make([]string, 0, len(wanted))
	for _, p := range wanted {
		if p.table.Rel == "" {
			// A producer that did not fill Rel cannot be described, and a
			// preflight over SOME of the tables would pass while the file still
			// broke on one it never checked.
			return
		}
		rels = append(rels, p.table.Rel)
	}

	b.WriteString("-- Every table below has to still be in that snapshot. A table dropped at the\n")
	b.WriteString("-- source leaves it, and DuckDB binds a view when it is created, so without\n")
	b.WriteString("-- this the script would stop at that one view and never define the rest.\n")
	// Both variables are read back two statements below and never again, so a
	// shared name would cost nothing today. They carry the schema anyway: a
	// name that is safe only because of WHEN it is read stops being safe the
	// day something reads it later.
	missing, checked := in.sessionName(missingVar), in.sessionName(checkVar)
	b.WriteString("SET VARIABLE " + missing + " = (\n")
	b.WriteString("  SELECT string_agg(t, ', ' ORDER BY t) FROM (VALUES\n")
	for i, rel := range rels {
		sep := ","
		if i == len(rels)-1 {
			sep = ""
		}
		fmt.Fprintf(b, "    (%s)%s\n", sqlString(rel), sep)
	}
	b.WriteString("  ) AS x(t)\n")
	// `**` and not `*/`, even though every Rel in this layout is exactly
	// schema/table.parquet. The two would agree today and the recursion costs
	// nothing at this depth, but snapshotRel returns EVERYTHING after the
	// snapshot directory, so a layout that ever nested one level deeper would
	// leave the glob listing less than the list it is compared against. That
	// does not lose the check, it inverts it: every table looks missing and a
	// perfectly healthy file is refused before it creates anything, which is
	// the worst outcome this code has. `**` is a superset at every depth
	// (verified: it matches one, two and three levels), so it cannot.
	// COLLATE C: file names are bytes, and a session default collation that
	// folds case (the SQL sandbox) must not make ORDER_ITEMS.parquet pass
	// for order_items.parquet on a case-sensitive file system.
	if in.listsOnce() {
		// The session's one listing, taken by the statement just above, not a
		// second listing of the same snapshot.
		fmt.Fprintf(b, "  WHERE (%s || t) COLLATE C NOT IN (SELECT unnest(struct_extract(%s, 'files')) COLLATE C));\n", dir, filesVarExpr(in))
	} else {
		fmt.Fprintf(b, "  WHERE (%s || t) COLLATE C NOT IN (SELECT file COLLATE C FROM glob(%s || '**/*.parquet')));\n", dir, globDir)
	}
	// Raised through a SET rather than a bare SELECT so a clean file prints
	// nothing. A SELECT here puts a one-row NULL table in front of every reader
	// who has nothing wrong.
	//
	// The condition is on missingVar and NOT inside error()'s argument, because
	// error() is a scalar function and PROPAGATES NULL: error('x ' || NULL)
	// returns NULL instead of raising, so a guard assembled by concatenation
	// disarms itself the moment any piece of it is NULL. That also decides what
	// happens under FollowNewest when nothing is marked and the directory is
	// NULL: the whole check evaluates to NULL and raises nothing. It fails OPEN
	// there on purpose, because the emitter above has already raised its own
	// refusal naming the root, and a second message about missing tables would
	// only describe the same absent snapshot in worse words.
	fmt.Fprintf(b, "SET VARIABLE %s = (SELECT CASE WHEN getvariable('%s') IS NOT NULL\n", checked, missing)
	fmt.Fprintf(b, "  THEN error(%s || getvariable('%s') ||\n",
		sqlString("bintrail views: these tables are not in the newest snapshot any more: "), missing)
	// Naming where it looked is what DuckDB's own "No files found" gave the
	// reader before this check existed, and it is the half that says whether the
	// table moved or the whole snapshot is the wrong one. Under FollowNewest the
	// file cannot know the directory until the query runs, so it has to come
	// from the variable rather than from a literal here.
	fmt.Fprintf(b, "    %s || %s ||\n", sqlString(". Looked in "), dir)
	fmt.Fprintf(b, "    %s) END);\n\n",
		sqlString(". If they were dropped or renamed, download this file again."))
}

// snapshotDirExpr returns TWO SQL expressions for the snapshot directory the
// state views read, both with a trailing separator, or ok=false for a file that
// does not follow one.
//
// They differ, and the difference is load-bearing. The first is compared
// against glob's OUTPUT, so it must be the LITERAL path. The second is
// concatenated into glob's PATTERN, where `[`, `*` and `?` are syntax.
//
// One of those is a real failure and the rest are hygiene, which is worth
// stating so nobody credits this with a guard it does not have. A `[` in the
// root makes the listing return NOTHING, so every table grades missing and a
// healthy file is refused before it creates anything — the worst outcome this
// code has. A `*` or `?` makes it match SIBLING directories, which cannot
// produce a wrong verdict: the comparison side is the literal, and an
// over-matched sibling is spelled with its own directory name, so it never
// equals the literal and the real file is still matched. They are escaped
// anyway because a pattern that means something other than its own path is a
// trap waiting for the next reader, not because a bug is behind them.
//
// DuckDB does not honour a backslash escape here; a single-character class does,
// which is what globLiteral builds. FollowNewest needs no escaping: its value is
// itself a glob RESULT, and a root whose text is a pattern never reaches it,
// because ApplyFollow does not follow one (#2246: writeNewestSnapshotVar's
// glob does not raise on such a root, it matches a sibling root too). The
// pointer variant (#2052) builds the value from the raw root, and
// UseNewestPointer refuses such a root on its own account.
func snapshotDirExpr(in Input) (dir, globDir string, ok bool) {
	switch in.Follow {
	case FollowNewest:
		v := "getvariable('" + in.sessionName(newestVar) + "')"
		return v, v, true
	case FollowPointer:
		// filepath.Join, not a hand-built string off the raw BaselineSource.
		// Join CLEANS, which is what the paths in the view bodies were built
		// with, and trimming one trailing slash off the flag as typed does not:
		// a root ending "//" produced ".../001//current/" here while the bodies
		// read ".../001/current/...", so every table compared unequal and a
		// perfectly healthy file was refused. Same class as the Rel divergence
		// this file's preflight exists behind — one derivation, not two.
		lit := filepath.ToSlash(filepath.Join(in.BaselineSource, baseline.CurrentLinkName)) + "/"
		return sqlString(lit), sqlString(globLiteral(lit)), true
	}
	return "", "", false
}

// globLiteral makes s match itself under DuckDB's glob, by wrapping every
// pattern metacharacter in a single-character class.
//
// Verified against DuckDB rather than assumed: a backslash does NOT escape
// (`meta\[1\]` matches nothing), a class DOES (`meta[[]1]` matches), `[` alone
// under-matches to zero, and `*` and `?` over-match to siblings. `{` is wrapped
// too: alone it is inert, but a second one turns the pair into brace expansion.
//
// Built in ONE pass. Escaping `[` first and then the others would re-process the
// brackets this function just introduced.
func globLiteral(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '[', '*', '?', '{':
			b.WriteByte('[')
			b.WriteRune(r)
			b.WriteByte(']')
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// fileGlob is the pattern that names the one file at path, for read_parquet,
// which takes a path as a glob (#2235): globLiteral. Named for its use: every
// table file and chain file a view reads goes through it. A path it cannot
// name (one with a backslash that a view would read through a pattern,
// unnameableFile) never reaches it: that table has no view.
func fileGlob(path string) string { return globLiteral(path) }

// FileGlob is fileGlob, for a caller that has to name a path the way the
// views do: the SQL sandbox allows a statement its directories by their
// text, and the text a view reads through is this one.
func FileGlob(path string) string { return fileGlob(path) }

// globLiteralSQL is fileGlob as a SQL expression over expr, for a path that
// is only known when the statement runs: the same four characters, each
// wrapped in a class, in one pass.
func globLiteralSQL(expr string) string {
	return "regexp_replace(" + expr + `, '([\[*?{])', '[\1]', 'g')`
}

// writeNewestStateBody emits one state view's body under FollowNewest: a read of
// ONE Parquet file, whose directory comes from the session variable.
//
// A table that has left the newest snapshot fails here, loudly, with DuckDB's
// own "No files found that match the pattern" naming the exact path it looked
// for. That is the guarantee this mechanism exists to keep: reading as EMPTY a
// table that should have had rows is a worse answer than reading a stale one.
//
// The CASE around the variable is the other loud failure (#1583). Views
// PERSIST in a database file; the session variable does not. Reopening a
// lake.db in a new session (duckdb -ui included) lists every view and fails
// the first read with DuckDB's own "read_parquet cannot take NULL list as
// parameter", which names nothing the reader can act on. The CASE makes that
// read name its own cause instead. It costs nothing at CREATE time only
// because the generated file SETs the variable before it creates any view —
// error() raises when the CASE is BOUND with the variable still null, so a
// producer must never emit these bodies ahead of writeNewestSnapshotVar.
func writeNewestStateBody(b *strings.Builder, in Input, t BaselineTable) {
	// The schema's own variable, read on every query: see Input.sessionName for
	// what a shared one would return.
	newest := in.sessionName(newestVar)
	path := func(rel string) string {
		return fmt.Sprintf("CASE WHEN getvariable('%s') IS NULL\n    THEN error(%s)\n    ELSE getvariable('%s') || %s END",
			newest, sqlString(newestVarUnsetMsg), newest, sqlString(rel))
	}
	once := in.listsOnce()
	// listed is path() for a glob under listsOnce: the files of the session's
	// one listing that match it, in the listing's order, instead of the glob
	// itself, which would list the store again.
	//
	// Only when that listing was taken for the snapshot newestVar names NOW.
	// A session that re-ran the first statement alone, or set newestVar by
	// hand, or reopened a database file, has no listing for it: the read then
	// falls back to the glob, which is slower and never wrong.
	listed := func(glob string) string {
		fv := filesVarExpr(in)
		pattern := fmt.Sprintf("getvariable('%s') || %s", newest, sqlString(glob))
		// Each listed file is named through globLiteralSQL: read_parquet
		// takes every entry of a list as a glob again, so the file of a
		// table named "order[st]" read the pair of "orders" and not its own
		// (#2235).
		//
		// The GLOB operator lets `*` cross a "/", which the store's glob does
		// not: a file in a subdirectory named like this table's chain would
		// join the list, and the posdel read takes its columns from the first
		// entry. Nothing after the table's own directory may hold a "/".
		dirOf := fmt.Sprintf("getvariable('%s') || %s", newest, sqlString(t.Rel[:strings.LastIndex(t.Rel, "/")+1]))
		return fmt.Sprintf("CASE WHEN getvariable('%s') IS NULL\n    THEN error(%s)\n"+
			"    WHEN struct_extract(%s, 'dir') IS DISTINCT FROM getvariable('%s')\n    THEN [%s]\n"+
			"    ELSE [%s FOR f IN struct_extract(%s, 'files') IF f GLOB (%s) AND NOT contains(substr(f, length(%s) + 1), '/')] END",
			newest, sqlString(newestVarUnsetMsg), fv, newest, pattern, globLiteralSQL("f"), fv, pattern, dirOf)
	}
	if t.DeltaLegacy {
		// A pair written by v0.83.0 has no sequence number, so the globs of
		// the branch below do not match it and the view returned the table's
		// file alone, with no error (#2242). Read here as the pointer mode
		// reads it: its three files by name. The next refresh rewrites such
		// a table in full, and this view then stops with DuckDB's "No files
		// found" on the pair until the views are generated again, as it does
		// under the pointer.
		fmt.Fprintf(b, "  %s;\n", deltaStateBody(t, t.Rel, path, false))
		return
	}
	if t.Delta || chainReady(in, t) {
		if once {
			posdel, upserts := baseline.TableDeltaFollowGlobs(t.Rel)
			fmt.Fprintf(b, "  %s;\n", ordered(t, func(replace string) string {
				return baseline.TableDeltaFollowStateSQL(path(fileGlob(t.Rel)), listed(posdel), listed(upserts), t.Rel, replace)
			}))
			return
		}
		fmt.Fprintf(b, "  %s;\n", deltaStateBody(t, t.Rel, path, false))
		return
	}
	// The guard's pattern is built beside the variable, not through path():
	// an unset variable is already reported by the read itself.
	plain, rng := deltaAppearedPatterns(t.Rel)
	guard := "\n  " + deltaAppearedGuard(fmt.Sprintf("getvariable('%s') || %s", newest, sqlString(plain)),
		fmt.Sprintf("getvariable('%s') || %s", newest, sqlString(rng)), t)
	read := "read_parquet(" + path(fileGlob(t.Rel)) + ")" + guard
	if replace := replaceClause(t); replace != "" {
		fmt.Fprintf(b, "  SELECT * REPLACE (%s)\n", replace)
		fmt.Fprintf(b, "  FROM %s;\n", read)
		return
	}
	fmt.Fprintf(b, "  SELECT * FROM %s;\n", read)
}

// fileAloneComment says, above a following view that reads its table's file
// alone, why it does and what will stop it, so the refusal it raises later is
// not the first the reader hears of it. A table with a reserved column is not
// named: it never gets a chain, so its view never refuses.
func fileAloneComment(in Input, t BaselineTable) string {
	if !in.Follow.follows() || t.Delta || t.DeltaReserved || chainReady(in, t) {
		return ""
	}
	why := "its schema could not be read"
	if t.SchemaKnown {
		why = "another table in its schema has a name that starts with \"" + commentSafe(t.Table) + ".\""
	}
	return "reads the table file alone because " + why + ". If a refresh writes changes beside the file, " +
		"this view stops with an error until the views are generated again"
}

// chainReady says whether a FOLLOWING state view of a table with no chain
// today may read the table through the chain-aware body anyway (#1733). The
// next refresh of a changed table writes a chain beside it, and a view
// reading the file alone would then have to refuse (deltaAppearedGuard), so
// a views file, or a DuckDB database built from one that a BI tool opens,
// would stop answering minutes after it was made.
//
// Three cases keep the file-alone body and its guard, because the chain-aware
// one is not safe there and the guard never answers wrong:
//
//   - The table's schema was not read. Nothing below can be checked.
//   - The table has a column a table delta reserves. It never gets a chain,
//     and the chain-aware SQL does not bind over it at all.
//   - Another table in the same schema is named "<table>.<anything>". Only a
//     name whose next six characters fit TableDeltaFollowGlobs' classes
//     (six digits, or "parque...") can match the chain globs, where
//     union_by_name would merge its columns into this view's shape. Every
//     such sibling is excluded on purpose: the rule is one prefix test
//     rather than a copy of the glob, and the cost is a guard on a table
//     that did not need one. A table created with such a name after the file
//     was generated is the residual TableDeltaFollowGlobs names.
func chainReady(in Input, t BaselineTable) bool {
	if !t.SchemaKnown || t.DeltaReserved {
		return false
	}
	prefix := strings.ToLower(t.Table) + "."
	for _, o := range in.Baselines {
		if strings.EqualFold(o.Schema, t.Schema) && strings.HasPrefix(strings.ToLower(o.Table), prefix) {
			return false
		}
	}
	return true
}

// deltaStateBody is the state view's body for a table with a delta, and for
// a following view's table that chainReady clears: the chain's state
// (baseline.TableDeltaStateSQL over the chain's files, or
// baseline.TableDeltaOnePairStateSQL when a pinned chain is one pair or has
// its resolved pair) or, for a snapshot written by v0.83.0, its unnumbered
// pair's state. p is the table file's
// path or Rel, and expr turns such a string into the SQL expression the
// producer's following mode wants (a literal, or the variable-prefixed CASE).
// pinned says the view reads these files forever: then the chain is named
// file by file (BaselineTable.DeltaFiles says why); a following view reads
// the chain through globs that also match the table's file, so it keeps
// answering when a later snapshot holds the table with no chain.
func deltaStateBody(t BaselineTable, p string, expr func(string) string, pinned bool) string {
	return ordered(t, func(replace string) string { return deltaStateStar(t, p, expr, pinned, replace) })
}

// deltaStateStar is deltaStateBody around a star, with the REPLACE list to
// apply to it; ordered decides whether the star is what the view returns.
func deltaStateStar(t BaselineTable, p string, expr func(string) string, pinned bool, replace string) string {
	if t.DeltaLegacy {
		stem := fileGlob(strings.TrimSuffix(p, ".parquet"))
		return baseline.LegacyTableDeltaStateSQL(expr(fileGlob(p)), expr(stem+baseline.TableDeltaPosdelSuffix),
			expr(stem+baseline.TableDeltaUpsertsSuffix), replace)
	}
	if pinned && (len(t.DeltaFiles) == 1 || t.DeltaResolved != nil) {
		// One pair holds each key once, so its rows are the newest versions
		// already: no aggregate and no join to find them (#2231). The pair
		// is the chain's only one, or the whole chain merged into one beside
		// the snapshots. Its two files are named through globLiteral like
		// the table's: the join's name filter, which keeps a table named
		// "or?ers" from reading the ROWS of the pair of "orders", is not in
		// this SQL.
		f := t.DeltaResolved
		if f == nil {
			f = &t.DeltaFiles[0]
		}
		if t.DeltaNoRows {
			// The pair holds no row: the state is the base's rows (#3744).
			return baseline.TableDeltaOnePairNoRowsStateSQL(expr(fileGlob(p)), expr(fileGlob(f.Posdel)), expr(fileGlob(f.Upserts)), replace)
		}
		if t.DeltaNoDead {
			// Its posdel is empty: the base's rows are all alive (#2478).
			return baseline.TableDeltaOnePairNoDeadStateSQL(expr(fileGlob(p)), expr(fileGlob(f.Posdel)), expr(fileGlob(f.Upserts)), replace)
		}
		if t.DeltaDeadRange != nil {
			// Every dead row lies in that stretch: the rest of the base is
			// read without the join (#2478).
			return baseline.TableDeltaOnePairRangeStateSQL(expr(fileGlob(p)), expr(fileGlob(f.Posdel)), expr(fileGlob(f.Upserts)), *t.DeltaDeadRange, replace)
		}
		return baseline.TableDeltaOnePairStateSQL(expr(fileGlob(p)), expr(fileGlob(f.Posdel)), expr(fileGlob(f.Upserts)), replace)
	}
	if pinned && len(t.DeltaFiles) > 0 {
		posdels := make([]string, 0, len(t.DeltaFiles))
		upserts := make([]string, 0, len(t.DeltaFiles))
		for _, f := range t.DeltaFiles {
			// Through globLiteral although the name filter drops a
			// neighbour's rows: the files a pattern admits give the read
			// their columns and types first (BaselineTable.DeltaFiles).
			posdels = append(posdels, expr(fileGlob(f.Posdel)))
			upserts = append(upserts, expr(fileGlob(f.Upserts)))
		}
		return baseline.TableDeltaStateSQL(expr(fileGlob(p)), "["+strings.Join(posdels, ", ")+"]", "["+strings.Join(upserts, ", ")+"]", p, replace)
	}
	if pinned {
		posdel, upserts := baseline.TableDeltaGlobs(p)
		return baseline.TableDeltaStateSQL(expr(fileGlob(p)), expr(posdel), expr(upserts), p, replace)
	}
	// A following view outlives the snapshot it was generated against, and a
	// later one can hold this table rewritten in full with no chain beside it
	// (#1918: a refresh or a full backup with table deltas off). These globs
	// also match the table's own file, so the view reads the base alone then
	// instead of failing on a glob that matches nothing.
	posdel, upserts := baseline.TableDeltaFollowGlobs(p)
	return baseline.TableDeltaFollowStateSQL(expr(fileGlob(p)), expr(posdel), expr(upserts), p, replace)
}

// deltaAppearedPatterns are the two globs deltaAppearedGuard counts: the
// plain upserts files of the table's chain (#1718) and the range ones a
// compaction writes (#1723). Each always holds a wildcard (the digit
// classes), which the guard needs over S3, and each matches its shape
// exactly, so a neighbouring table's pairs never trip this table's guard.
// Two exact shapes rather than the wider TableDeltaGlobs: today every
// chain the daemon writes keeps a plain pair (the job merges all but the
// last), but nothing outside consoleapp enforces that, and the listing
// accepts a chain of one range alone, so the guard looks for both.
func deltaAppearedPatterns(p string) (plain, rng string) {
	digits := strings.Repeat("[0-9]", baseline.TableDeltaSeqWidth)
	stem := globLiteral(strings.TrimSuffix(p, ".parquet")) + "."
	return stem + digits + baseline.TableDeltaUpsertsSuffix, stem + digits + "-" + digits + baseline.TableDeltaUpsertsSuffix
}

// deltaAppearedGuard is the WHERE clause a FOLLOWING state view over a table
// with NO delta carries when chainReady refuses it the chain-aware body
// (#1638, #1733): every other following view reads the chain, whether or not
// one exists yet, and needs no guard. plain and rng are SQL expressions for the
// two globs of deltaAppearedPatterns, matching the table's .upserts files
// and nothing else.
//
// A view's shape is fixed when it is generated, and a following view outlives
// the snapshot it was generated against. Once a chain appears,
// the table's file stops being rewritten: it becomes the table as it was when
// its chain of deltas started, and a view reading it alone would show that as
// the newest state, with no error, for up to a day. So the view looks for the
// delta on every read and refuses once one is there. A view with the
// chain-aware body needs no guard in either direction: it reads the table's file with
// whatever chain is beside it, none included (#1918,
// baseline.TableDeltaFollowGlobs), so it stays right once deltas are off.
//
// Three things verified against DuckDB 1.5.5 rather than assumed. The guard
// survives in a persisted view and fires per query. error() behind a CASE whose
// condition is a subquery is not folded at bind time, so a healthy view binds.
// And the pattern must hold a wildcard (the digit classes): a glob over an exact s3:// key
// lists nothing and reports the key as found. On a 40M-row file the guard adds
// nothing measurable to a full-table sum.
func deltaAppearedGuard(plain, rng string, t BaselineTable) string {
	msg := fmt.Sprintf("bintrail views: %s.%s now has a table delta beside its file, and this view reads the file alone, "+
		"so it would show the table as it was when it was last written in full. Generate the views again", t.Schema, t.Table)
	return fmt.Sprintf("WHERE CASE WHEN (SELECT count(*) FROM glob(%s)) + (SELECT count(*) FROM glob(%s)) > 0 THEN error(%s) ELSE true END",
		plain, rng, sqlString(msg))
}

// sanitizeIdent reduces a name to a bare word, for the session variables and
// secrets derived from Input.Database: those are written bare and inside
// string literals, where quoting is not available. Never for a view name: a
// view is named exactly like its source table (#2013).
func sanitizeIdent(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r + ('a' - 'A'))
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// quoteIdent renders a SQL identifier with double quotes, doubling any embedded
// quote.
func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// sqlString renders a SQL string literal, doubling any embedded quote. Every
// path this package interpolates goes through it — a bucket or directory name
// containing an apostrophe is unusual but entirely legal, and the generated file
// is meant to be executed.
func sqlString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// trimTrailingComma removes the "," a projection loop just wrote, so the last
// column does not need a special case at every call site.
func trimTrailingComma(b *strings.Builder) {
	s := b.String()
	if strings.HasSuffix(s, ",\n") {
		b.Reset()
		b.WriteString(strings.TrimSuffix(s, ",\n"))
	}
}

// anyStoreHasKeys reports a bucket store that signs with keys of its own, which
// views.sql renders as credential_chain like every other secret.
func anyStoreHasKeys(stores map[string]storage.BucketStore) bool {
	for _, st := range stores {
		if st.HasKeys() {
			return true
		}
	}
	return false
}

// TableTail is a table's tail as a pinned state view reads it: its files, a
// chain oldest first whose newest file carrying a key holds that key's row
// (baseline.TableTailChainStateSQL), and the table's key columns.
type TableTail struct {
	Paths []string
	PK    []string
}

// tailStateBody is a pinned state view's body for a table with a tail: its
// published state, built with no REPLACE, with the tail over it, the casts
// and the column order applied over both (ordered).
func tailStateBody(t BaselineTable) string {
	return tailStateBodyOver(t, func(published string) string { return published })
}

// tailStateBodyOver is tailStateBody with the published state passed through
// over first (TailParts reads the tail's rows alone through it).
func tailStateBodyOver(t BaselineTable, over func(published string) string) string {
	published := "SELECT * FROM read_parquet(" + sqlString(fileGlob(t.Path)) + ")"
	if t.Delta {
		published = deltaStateStar(t, t.Path, sqlString, true, "")
	}
	published = over(published)
	return ordered(t, func(replace string) string {
		// Through globLiteral like every file a view names (#2235): a table
		// named "a*b" has a tail file with that name in it.
		segs := make([]string, len(t.Tail.Paths))
		for i, p := range t.Tail.Paths {
			segs[i] = sqlString(fileGlob(p))
		}
		return baseline.TableTailChainStateSQL(published, segs, t.Tail.PK, replace)
	})
}

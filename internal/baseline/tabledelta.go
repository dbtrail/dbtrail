package baseline

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"regexp"
)

// A table delta (#1638, #1718) is a CHAIN of small file pairs a `baseline
// refresh` run with deltas on writes BESIDE a table's Parquet file instead of
// rewriting it. One pair per refresh, and no pair is ever rewritten:
//
//	<snapshot>/<schema>/<table>.parquet          the base, carried forward untouched
//	<snapshot>/<schema>/<table>.000000.posdel    the chain's start: an EMPTY pair written by
//	<snapshot>/<schema>/<table>.000000.upserts   the full backup or the compaction the base came from
//	<snapshot>/<schema>/<table>.000001.posdel    refresh 1 of the chain: row numbers of base rows
//	<snapshot>/<schema>/<table>.000001.upserts   this window killed / the rows it changed or added
//	<snapshot>/<schema>/<table>.000002.posdel    refresh 2, and so on
//	<snapshot>/<schema>/<table>.000002.upserts
//
// The table's state at the snapshot is the base minus every row number named
// in any .posdel, plus the newest version of each key across the .upserts,
// where the newest version is not a tombstone. A .upserts row carries two
// technical columns besides the table's own: TableDeltaPKColumn, the canonical
// key string the fold builds (the same string the index stores as pk_values),
// and TableDeltaOpColumn, "u" for a current image or "d" for a tombstone. A
// tombstone is what lets a row added in window 3 and deleted in window 7
// disappear without touching window 3's file.
//
// Earlier pairs travel into the next snapshot by hard link, like the base. So
// a refresh writes ONE pair, proportional to its own window, and the chain's
// accumulated rows are never rewritten (#1718 measured the previous layout,
// one rewritten pair per table, at 28 µs per accumulated row per refresh).
//
// Sequence 0 is always present. It marks where the chain started, and it
// keeps the layout the same between a full backup and the refreshes after it.
// (A following view no longer depends on it to find a file: since #1918 its
// globs also match the table's own file, see TableDeltaFollowGlobs.)
//
// # Why the files do not end in .parquet
//
// They ARE Parquet files. The suffix is what keeps every reader that predates
// them correct: snapshot listings, the S3 glob and prune's keeper computation
// all select on ".parquet", so none of them can mistake a delta for a table
// (the integrity manifest, which must cover them, selects on all three
// suffixes). And a reader that knows nothing about deltas still gets
// the right answer from the base alone, because the base keeps its own footer
// anchor and the index holds every event since: the delta is an optimisation
// for whoever reads STATE straight from the files (`bintrail views`), never the
// only copy of a change.
//
// What such a reader does need is the right lower bound for its event fetch,
// and that is MetaKeyDeltaChainStart — see reconstruct.FindBaseline.
//
// # The v0.83.0 layout
//
// v0.83.0 wrote one pair per table with no sequence (<table>.posdel /
// <table>.upserts) and rewrote it on every refresh. Such a pair is recognised
// (TableDeltaChain.Legacy) so that a snapshot on disk from before the upgrade
// can still be described by `bintrail views` and bounded by FindBaseline, and
// a refresh that finds one compacts the table once and starts a numbered chain.
const (
	TableDeltaPosdelSuffix  = ".posdel"
	TableDeltaUpsertsSuffix = ".upserts"
	// TableDeltaPosColumn is the single column of a .posdel file: 0-based row
	// numbers into the base, as DuckDB's file_row_number reports them.
	TableDeltaPosColumn = "pos"
	// TableDeltaPKColumn and TableDeltaOpColumn are the technical columns of a
	// .upserts file, after the table's own.
	TableDeltaPKColumn = "bintrail_pk"
	TableDeltaOpColumn = "bintrail_op"
	TableDeltaOpUpsert = "u"
	TableDeltaOpDelete = "d"
	// TableDeltaSeqWidth is the zero-padded width of the sequence in a file
	// name. Fixed, so that lexical order IS sequence order: the state SQL
	// orders versions of a key by file name.
	TableDeltaSeqWidth = 6
	TableDeltaMaxSeq   = 999999
	// TableDeltaLegacySeq is the sequence ParseTableDeltaName reports for the
	// v0.83.0 layout.
	TableDeltaLegacySeq = -1
)

// Footer keys written on BOTH files of every pair of a table delta.
const (
	// MetaKeyDeltaChainStart is the directory time of the snapshot the chain of
	// deltas over this base STARTED from, RFC3339. Every event the chain holds
	// is at or after it, and none of the table's events sit between the base's
	// anchor and it. A reader that ignores the delta and folds the index over
	// the base must bound its fetch from HERE, not from the directory the files
	// were found in: that directory moves forward with every refresh while the
	// base's anchor does not, and the fetch's coarse time floor is derived from
	// it (query.Options.SincePos).
	MetaKeyDeltaChainStart = "bintrail.delta_chain_start"
	// MetaKeyDeltaBaseAnchor / MetaKeyDeltaBaseSize identify the exact base the
	// row numbers were computed against ("<binlog file>:<pos>" from the base's
	// footer, and its size in bytes). A row number means nothing against any
	// other file, so a delta whose base does not match is never applied.
	MetaKeyDeltaBaseAnchor = "bintrail.delta_base_anchor"
	MetaKeyDeltaBaseSize   = "bintrail.delta_base_size"
	// MetaKeyDeltaSeq is the pair's sequence in its chain, the same number the
	// file name carries; a footer that disagrees with its name is a damaged pair.
	// On a RANGE pair (#1723, a minor compaction of pairs lo..hi) it is the
	// HIGH end, and MetaKeyDeltaSeqLo the low one; absent on a plain pair.
	MetaKeyDeltaSeq   = "bintrail.delta_seq"
	MetaKeyDeltaSeqLo = "bintrail.delta_seq_lo"
	// MetaKeyDeltaRows is the rows the resolved state holds once this pair is
	// applied (#2505): the refresh's running count, rows before the window
	// plus its INSERT events minus its DELETE events, which the next pair
	// starts from and a rewrite is checked against. Absent on a pair written
	// before the count existed, or after one whose count was unknown.
	MetaKeyDeltaRows = "bintrail.delta_rows"
)

// TableDeltaPaths returns where the pair of sequence seq of a table's delta
// sits, given the path (or s3:// URL) of its base .parquet file.
func TableDeltaPaths(basePath string, seq int) (posdel, upserts string) {
	stem := strings.TrimSuffix(basePath, ".parquet") + "." + fmt.Sprintf("%0*d", TableDeltaSeqWidth, seq)
	return stem + TableDeltaPosdelSuffix, stem + TableDeltaUpsertsSuffix
}

// TableDeltaRangePaths returns where the RANGE pair covering sequences
// lo..hi (#1723) sits: "<stem>.<lo>-<hi>.posdel" / ".upserts", both ends
// zero-padded, so the name sorts by its low end among plain names and the
// state SQL's order by file name stays sequence order.
func TableDeltaRangePaths(basePath string, lo, hi int) (posdel, upserts string) {
	stem := strings.TrimSuffix(basePath, ".parquet") + "." +
		fmt.Sprintf("%0*d-%0*d", TableDeltaSeqWidth, lo, TableDeltaSeqWidth, hi)
	return stem + TableDeltaPosdelSuffix, stem + TableDeltaUpsertsSuffix
}

// legacyTableDeltaPaths is TableDeltaPaths for the v0.83.0 layout.
func legacyTableDeltaPaths(basePath string) (posdel, upserts string) {
	stem := strings.TrimSuffix(basePath, ".parquet")
	return stem + TableDeltaPosdelSuffix, stem + TableDeltaUpsertsSuffix
}

// TableDeltaGlobs returns the DuckDB glob patterns that match every numbered
// .posdel / .upserts of a table's chain and nothing else: not a sibling table
// that shares the prefix, not the v0.83.0 pair, not a file with letters where
// the sequence goes. The base path's own glob metacharacters are escaped.
//
// The pattern always holds a wildcard, and that is not a detail: verified
// against DuckDB 1.5.5, glob() over an s3:// pattern with NO wildcard makes no
// request and returns the pattern itself as its one row.
//
// Since #1723 the glob is "<stem>.<6 digits>*<suffix>": it admits the plain
// pairs and the range pairs a minor compaction writes. It is deliberately
// WIDER than the layout (it would also match the pairs of a table named
// "<stem>.000001x"), because DuckDB offers no exact alternative: a glob has
// no alternation, a list of globs fails as a whole when one of them matches
// nothing (a chain with no range pair yet is the normal case), and a table
// function cannot take a subquery. TableDeltaStateSQL narrows the match
// back to the layout with TableDeltaNameFilter on the file name: the
// neighbour's ROWS never reach the state. Its COLUMNS can: read_parquet
// unifies the column set and types (union_by_name) at bind time, before any
// row is filtered, so a neighbour with an extra column, or the same column
// in another type, changes the shape of what the glob reads. Every reader
// that has the chain in hand (reconstruct, a pinned view) names the files
// exactly instead. A following view, which reads whatever chain is beside
// the table when it is queried, uses TableDeltaFollowGlobs, which widens
// these by the table's own file (#1918).
func TableDeltaGlobs(basePath string) (posdel, upserts string) {
	stem := escapeGlob(strings.TrimSuffix(basePath, ".parquet")) + "." + strings.Repeat("[0-9]", TableDeltaSeqWidth) + "*"
	return stem + TableDeltaPosdelSuffix, stem + TableDeltaUpsertsSuffix
}

// TableDeltaNameFilter is the SQL predicate that narrows what TableDeltaGlobs
// matched to exactly the table's chain: the file NAME (the path after its
// last "/") is the table's stem, a plain or a range sequence, the suffix.
// It reads the `filename` column read_parquet adds.
func TableDeltaNameFilter(basePath, suffix string) string {
	stem := strings.TrimSuffix(basePath, ".parquet")
	// Cut at the last "/" only, as ListTableDelta: the file's name may hold
	// a backslash (#2243).
	stem = stem[strings.LastIndexByte(stem, '/')+1:]
	six := fmt.Sprintf("[0-9]{%d}", TableDeltaSeqWidth)
	// Anchored at the start OR after a separator: a relative glob run from
	// inside the directory gives a bare file name, and a "/" anchor there
	// would drop every pair and read the base alone, without an error.
	re := `(^|/)` + regexp.QuoteMeta(stem) + `\.` + six + "(-" + six + ")?" + regexp.QuoteMeta(suffix) + "$"
	return "regexp_matches(filename, '" + strings.ReplaceAll(re, "'", "''") + "')"
}

// ParseTableDeltaName reads a file NAME (no directory) as a delta file:
// "<stem>.<seq>.posdel" / ".upserts" with a TableDeltaSeqWidth-digit seq, a
// range "<stem>.<lo>-<hi>.posdel" (#1723; seq is then the HIGH end, the
// sequence the chain has reached through it), or the v0.83.0
// "<stem>.posdel" / ".upserts" (seq == TableDeltaLegacySeq). stem is the
// table's file name without ".parquet". ok is false for anything else.
func ParseTableDeltaName(name string) (stem string, seq int, suffix string, ok bool) {
	stem, _, seq, suffix, ok = ParseTableDeltaRange(name)
	return stem, seq, suffix, ok
}

// ParseTableDeltaRange is ParseTableDeltaName with both ends: lo == hi for a
// plain pair, both TableDeltaLegacySeq for the v0.83.0 shape. A middle
// segment that is not exactly "<6 digits>" or "<6 digits>-<6 digits>" with
// lo < hi is part of the table's name.
func ParseTableDeltaRange(name string) (stem string, lo, hi int, suffix string, ok bool) {
	switch {
	case strings.HasSuffix(name, TableDeltaPosdelSuffix):
		suffix = TableDeltaPosdelSuffix
	case strings.HasSuffix(name, TableDeltaUpsertsSuffix):
		suffix = TableDeltaUpsertsSuffix
	default:
		return "", 0, 0, "", false
	}
	rest := strings.TrimSuffix(name, suffix)
	if rest == "" || strings.HasPrefix(rest, ".") {
		// Nothing, or a dotfile: never snapshot data.
		return "", 0, 0, "", false
	}
	if i := strings.LastIndexByte(rest, '.'); i > 0 {
		seg := rest[i+1:]
		switch len(seg) {
		case TableDeltaSeqWidth:
			if isDigits(seg) {
				n, _ := strconv.Atoi(seg)
				return rest[:i], n, n, suffix, true
			}
		case 2*TableDeltaSeqWidth + 1:
			a, b := seg[:TableDeltaSeqWidth], seg[TableDeltaSeqWidth+1:]
			if seg[TableDeltaSeqWidth] == '-' && isDigits(a) && isDigits(b) {
				l, _ := strconv.Atoi(a)
				h, _ := strconv.Atoi(b)
				if l < h {
					return rest[:i], l, h, suffix, true
				}
			}
		}
	}
	return rest, TableDeltaLegacySeq, TableDeltaLegacySeq, suffix, true
}

func isDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}

// TableDeltaFile is one pair of a chain: a plain pair (SeqLo == Seq) or a
// range pair covering sequences SeqLo..Seq (#1723). Seq is the sequence the
// chain has reached through this file.
type TableDeltaFile struct {
	Seq             int
	SeqLo           int
	Posdel, Upserts string
}

// Range reports whether the file is a range pair.
func (f TableDeltaFile) Range() bool { return f.SeqLo != f.Seq }

// PathsUnder is where this file's pair sits beside another base path (the
// same table in a newer snapshot): the carry-forward destination.
func (f TableDeltaFile) PathsUnder(basePath string) (posdel, upserts string) {
	if f.Range() {
		return TableDeltaRangePaths(basePath, f.SeqLo, f.Seq)
	}
	return TableDeltaPaths(basePath, f.Seq)
}

// TableDeltaChain is what sits beside one base: its numbered pairs, ascending
// by sequence and always starting at 0, or the v0.83.0 pair (Legacy).
type TableDeltaChain struct {
	Files []TableDeltaFile
	// Legacy marks the v0.83.0 layout; Files is then empty and the pair is in
	// LegacyPosdel / LegacyUpserts.
	Legacy                      bool
	LegacyPosdel, LegacyUpserts string
}

// Last is the highest-sequence pair: the one a refresh resumes from.
func (c *TableDeltaChain) Last() TableDeltaFile { return c.Files[len(c.Files)-1] }

// Paths returns every file of the chain, .posdel and .upserts, in sequence.
func (c *TableDeltaChain) Paths() []string {
	if c.Legacy {
		return []string{c.LegacyPosdel, c.LegacyUpserts}
	}
	out := make([]string, 0, 2*len(c.Files))
	for _, f := range c.Files {
		out = append(out, f.Posdel, f.Upserts)
	}
	return out
}

// ErrHalfTableDelta is the sentinel every HalfTableDeltaError matches: a
// sequence of a table's chain has only one of its two files, the chain does
// not run contiguously from sequence 0 (a whole pair is missing), or a table
// has both the numbered and the v0.83.0 layout. A pair
// is written together and published together, so half of it is a damaged
// snapshot, not a smaller delta: applying dead positions with no upserts
// deletes every row that sequence updated, and the reverse duplicates them.
var ErrHalfTableDelta = errors.New("the table's delta files do not form whole pairs")

// HalfTableDeltaError names the tables (by their base path) whose delta files
// do not form whole pairs. errors.Is(err, ErrHalfTableDelta) holds.
type HalfTableDeltaError struct{ Bases []string }

func (e *HalfTableDeltaError) Error() string {
	return ErrHalfTableDelta.Error() + " beside " + strings.Join(e.Bases, ", ")
}

func (e *HalfTableDeltaError) Is(target error) bool { return target == ErrHalfTableDelta }

// MarkTableDeltaFiles reads the file names of ONE directory (dir joined in
// front of each) and returns the chain beside each base, keyed by the base's
// path "<dir>/<stem>.parquet". Tables with no delta are absent. Half a pair
// anywhere is ErrHalfTableDelta naming every affected table.
//
// This is THE place file names are read: the local and S3 listings, the views
// producers and the console's download all come through here, so they cannot
// disagree about what a chain is.
func MarkTableDeltaFiles(dir string, names []string) (map[string]*TableDeltaChain, error) {
	join := func(name string) string {
		if strings.HasPrefix(dir, "s3://") {
			return strings.TrimRight(dir, "/") + "/" + name
		}
		return filepath.Join(dir, name)
	}
	type half struct {
		posdel, upserts string
		lo              int
	}
	byStem := map[string]map[int]*half{}
	for _, name := range names {
		stem, lo, seq, suffix, ok := ParseTableDeltaRange(name)
		if !ok {
			continue
		}
		seqs := byStem[stem]
		if seqs == nil {
			seqs = map[int]*half{}
			byStem[stem] = seqs
		}
		h := seqs[seq]
		if h == nil {
			h = &half{lo: lo}
			seqs[seq] = h
		}
		if h.lo != lo {
			// "000001-000006" and "000006" both end at 6: two files claim
			// the same sequence, and neither can be the chain's.
			h.posdel, h.upserts = "", ""
			continue
		}
		if suffix == TableDeltaPosdelSuffix {
			h.posdel = join(name)
		} else {
			h.upserts = join(name)
		}
	}
	out := map[string]*TableDeltaChain{}
	var damaged []string
	for stem, seqs := range byStem {
		base := join(stem + ".parquet")
		c := &TableDeltaChain{}
		bad := false
		for seq, h := range seqs {
			if h.posdel == "" || h.upserts == "" {
				bad = true
				continue
			}
			if seq == TableDeltaLegacySeq {
				c.Legacy, c.LegacyPosdel, c.LegacyUpserts = true, h.posdel, h.upserts
				continue
			}
			c.Files = append(c.Files, TableDeltaFile{Seq: seq, SeqLo: h.lo, Posdel: h.posdel, Upserts: h.upserts})
		}
		sort.Slice(c.Files, func(i, j int) bool { return c.Files[i].Seq < c.Files[j].Seq })
		switch {
		case bad:
		case c.Legacy && len(c.Files) > 0:
			bad = true // two layouts at once
		default:
			// Sequences are contiguous from 0: the writer never skips one (an
			// empty window writes nothing and does not consume a number), so
			// a hole is a whole pair LOST, and reading around it would drop
			// that window's changes from the state without an error. Worse
			// than half a pair, and refused the same way. With range pairs
			// (#1723) the rule is tiling: the first file starts at 0 and each
			// starts right after the previous one ends; an overlap means two
			// files carry the same window's changes twice.
			next := 0
			for _, f := range c.Files {
				if f.SeqLo != next {
					bad = true
					break
				}
				next = f.Seq + 1
			}
		}
		if bad {
			damaged = append(damaged, base)
			continue
		}
		out[base] = c
	}
	if len(damaged) > 0 {
		sort.Strings(damaged)
		return nil, &HalfTableDeltaError{Bases: damaged}
	}
	return out, nil
}

// ListTableDelta returns the chain beside the base at basePath, or nil when
// there is none. Absence is (nil, nil); any other failure to look is an error,
// because "could not look" read as "no delta" would silently hand the caller a
// stale state or a fetch window that starts too late.
func ListTableDelta(ctx context.Context, basePath string) (*TableDeltaChain, error) {
	chain, _, err := ListTableDeltaNames(ctx, basePath)
	return chain, err
}

// ListTableDeltaNames is ListTableDelta that also returns the names the
// listing saw beside the base (every file whose name starts with the
// table's), nil when the listing itself failed. A caller that has another
// question about the same names (whether a PostgreSQL table delta is there)
// asks it of these instead of listing again.
func ListTableDeltaNames(ctx context.Context, basePath string) (*TableDeltaChain, []string, error) {
	var dir string
	var names []string
	var err error
	if strings.HasPrefix(basePath, "s3://") {
		i := strings.LastIndexByte(basePath, '/')
		dir = basePath[:i]
		names, err = s3SiblingNames(ctx, basePath)
	} else {
		dir = filepath.Dir(basePath)
		names, err = localSiblingNames(dir)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("look for a table delta beside %s: %w", basePath, err)
	}
	if names == nil {
		names = []string{}
	}
	// The name after the last "/", and nothing else: a backslash is a legal
	// character of a file name where this runs, and cutting there too gave a
	// table named `a\orders` the chain of "orders" and hid its own (#2243).
	stem := strings.TrimSuffix(basePath[strings.LastIndexByte(basePath, '/')+1:], ".parquet")
	chain, err := TableDeltaChainIn(dir, names, stem)
	return chain, names, err
}

// TableDeltaChainIn is ListTableDelta over a listing already in hand: the
// chain beside <dir>/<stem>.parquet, read from the file names of dir, or nil
// when there is none. Only THIS table's files count: MarkTableDeltaFiles
// reports damage on every table of the directory, and a caller asking about
// one must not be refused for a sibling.
func TableDeltaChainIn(dir string, names []string, stem string) (*TableDeltaChain, error) {
	mine := names[:0:0]
	for _, n := range names {
		if s, _, _, ok := ParseTableDeltaName(n); ok && s == stem {
			mine = append(mine, n)
		}
	}
	chains, err := MarkTableDeltaFiles(dir, mine)
	if err != nil {
		return nil, err
	}
	return chains[dirJoin(dir, stem+".parquet")], nil
}

// LastFileUpserts is the upserts file of the chain's newest pair, the one a
// refresh resumes from and whose footer the newest fold stamped: the legacy
// pair for the v0.83.0 layout.
func (c *TableDeltaChain) LastFileUpserts() string {
	if c.Legacy {
		return c.LegacyUpserts
	}
	return c.Last().Upserts
}

func dirJoin(dir, name string) string {
	if strings.HasPrefix(dir, "s3://") {
		return strings.TrimRight(dir, "/") + "/" + name
	}
	return filepath.Join(dir, name)
}

// HasTableDelta reports whether the table whose base is at basePath has a
// delta beside it. See ListTableDelta for the error contract.
func HasTableDelta(ctx context.Context, basePath string) (bool, error) {
	c, err := ListTableDelta(ctx, basePath)
	return c != nil, err
}

func localSiblingNames(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// s3SiblingNames lists, with ONE request, every object that shares the
// table's stem: "<stem>.*". With a wildcard glob() lists, which returns zero
// rows for a key that is not there and an error for a bucket it could not
// list: exactly the split ListTableDelta needs.
func s3SiblingNames(ctx context.Context, basePath string) ([]string, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	defer db.Close()
	if err := duckdbutil.LoadHTTPFS(ctx, db); err != nil {
		return nil, fmt.Errorf("load httpfs extension: %w", err)
	}
	if err := duckdbutil.EnableS3CredentialChainFor(ctx, db, "", basePath); err != nil {
		return nil, err
	}
	q := fmt.Sprintf("SELECT file FROM glob('%s')", strings.ReplaceAll(deltaProbePattern(basePath), "'", "''"))
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			return nil, err
		}
		out = append(out, f[strings.LastIndexByte(f, '/')+1:])
	}
	return out, rows.Err()
}

// deltaProbePattern is the glob the S3 listing uses, given the base path:
// everything that shares the table's stem. It ALWAYS holds a wildcard; see
// s3SiblingNames for what a pattern without one does over S3.
func deltaProbePattern(basePath string) string {
	return escapeGlob(strings.TrimSuffix(basePath, ".parquet")) + ".*"
}

// escapeGlob makes s match itself under DuckDB's glob by wrapping every pattern
// metacharacter in a single-character class. Same rule as views.globLiteral,
// which records what was verified against DuckDB: a backslash does NOT escape,
// a class does.
func escapeGlob(s string) string { return duckdbutil.FileGlob(s) }

// TableDeltaStateSQL is THE definition of a table's state under a chain: the
// base minus every dead row number in any .posdel, plus the newest version of
// each key across the .upserts that is not a tombstone. One function, used by
// the compaction (reconstruct.materializeBaseWithDelta) and by `bintrail
// views`, so the state a view shows and the state a compaction folds from
// cannot drift apart. The one other reading is TableDeltaOnePairStateSQL
// (#2231), a statement's over a chain of one pair or over the chain's
// resolved pair, held to this one over random chains
// (TestOnePairState_randomChains).
//
// base is a SQL expression for the base's path (a quoted literal, or whatever
// the caller's following mode builds); posdelGlob and upsertsGlob are SQL
// expressions for the chain's two glob patterns (TableDeltaGlobs). replace,
// when not empty, is the body of a `REPLACE (...)` applied to both legs (the
// views' DECIMAL casts).
//
// Versions of a key are ordered by FILE NAME: every file of a chain shares its
// directory and stem, and the sequence is zero-padded, so lexical order is
// sequence order. BY NAME, not by position: every leg is written by the same
// writer from the same CREATE TABLE, so today they agree either way, and the
// day they do not a positional union would swap values between columns
// without an error.
//
// `pos IS NOT NULL` dates from when the dead rows were subtracted with NOT IN,
// where ONE NULL in the subquery made the predicate unknown for every row and
// the base vanished from the state without an error (verified against DuckDB
// 1.5.5). baseMinusDeadSQL ignores a NULL on its own; the filter stays, for a
// file the writer did not write.
//
// base, posdelGlob and upsertsGlob are SQL expressions (a quoted path, or the
// producer's variable-prefixed one); basePath is the table file's path as a
// plain string, for the name filter (#1723) that narrows the wider glob
// back to the chain. "<lo>-<hi>" sorts by its low end against a plain name,
// so the order by file name stays sequence order (verified against DuckDB
// 1.5.5).
func TableDeltaStateSQL(base, posdelGlob, upsertsGlob, basePath, replace string) string {
	upserts := fmt.Sprintf("SELECT * FROM read_parquet(%s, filename=true, union_by_name=true) WHERE %s",
		upsertsGlob, TableDeltaNameFilter(basePath, TableDeltaUpsertsSuffix))
	dead := fmt.Sprintf("SELECT \"%s\" FROM read_parquet(%s, filename=true) WHERE %s AND \"%s\" IS NOT NULL",
		TableDeltaPosColumn, posdelGlob, TableDeltaNameFilter(basePath, TableDeltaPosdelSuffix), TableDeltaPosColumn)
	return tableDeltaStateSQL(base, upserts, dead, replace)
}

// TableDeltaLatestSQL selects the newest version of every key from delta, a
// relation with the columns of the chain's .upserts files plus filename: one
// row per key, tombstones included, the technical columns kept, filename
// dropped: newest by sequence number, written as a join rather than a window. The
// daemon's merges used it first (#2126); the views read through it too since
// #2210 (tableDeltaStateSQL), except a pinned view over a chain of one pair
// or over the chain's resolved pair (#2231), which has no versions to choose
// between:
//
// Measured on the files of a 100 M row table with 15.1 M upserts in 24 pairs
// (DuckDB as vendored at the time, 2 threads, a temp directory to spill to):
// the window failed with an out-of-memory error at a 4 GB limit and PASSED at
// 1 GB, so it is not a matter of size; this join passed at every limit tried
// from 500 MB to 8 GB. With COLLATE C on its keys the same join failed at
// every limit, which is why the keys are compared as their UTF-8 bytes
// instead: bytes, whatever the session's default collation (the console's
// SQL sandbox folds case and accents), and what the join needs to stay out
// of core.
//
// encode(), NOT a cast to BLOB. The cast parses its input: it reads `\x41`
// as the byte for "A", refuses any other backslash and refuses every byte
// outside ASCII, and pk_values escapes a pipe as `\|` and a backslash as
// `\\`. With the cast, a table whose key holds either, or an accent, or
// that lives under a path outside ASCII, could not be merged at all.
//
// It relies on a key appearing at most once in one file, which every writer
// guarantees (a change map, disjoint spill groups, this function's own
// output): the window would return one row for a file that broke that, this
// returns each of them.
//
// delta is read twice. Not a CTE: DuckDB materializes one that is referenced
// twice, in memory.
//
// Newest is the pair's SEQUENCE NUMBER, read from the file name (the low end
// of a range pair, "<lo>-<hi>"), not the file name itself (#2210). Every
// file of a chain shares one directory and stem, so the two order the same
// way; but a file name is over a hundred bytes, and carrying it beside every
// key through the aggregate and the join took memory DuckDB's memory_limit
// does not count: measured over a sysbench-tpcc snapshot with 4 and 8.5 M
// upserts waiting (DuckDB 1.4.5, 2 GB, a temp directory), the process grew
// to 4.2 GB comparing names and stayed at 2.2 GB comparing numbers, with the
// same rows and two to three times faster. The number is computed where it
// is compared, never as a column, so no table column can collide with it. A
// file whose name carries no sequence number fails the statement on the
// CAST, loudly: every caller reads the chain through TableDeltaNameFilter or
// the chain's own listing, and a silent NULL here would drop that file's
// rows from the state.
func TableDeltaLatestSQL(delta string) string {
	pk := `"` + TableDeltaPKColumn + `"`
	seq := func(col string) string {
		return "CAST(regexp_extract(" + col + ", '[.]([0-9]{6})(-[0-9]{6})?[.]" + strings.TrimPrefix(TableDeltaUpsertsSuffix, ".") + "$', 1) AS INTEGER)"
	}
	return fmt.Sprintf("SELECT bintrail_u.* EXCLUDE (filename) FROM (%[1]s) AS bintrail_u "+
		"JOIN (SELECT encode(%[2]s) AS bintrail_k, max(%[3]s) AS bintrail_f FROM (%[1]s) GROUP BY 1) AS bintrail_m "+
		"ON encode(bintrail_u.%[2]s) = bintrail_m.bintrail_k AND %[4]s = bintrail_m.bintrail_f",
		delta, pk, seq("filename"), seq("bintrail_u.filename"))
}

// TableDeltaMergeStateSQL is TableDeltaStateSQL for the daemon's compaction
// (reconstruct.materializeBaseWithDelta), with no REPLACE. Since #2210 the
// views read the newest version of each key through the same join, so the two
// are one statement; a pinned view over a chain of one pair, or over the
// chain's resolved pair, has no join (TableDeltaOnePairStateSQL).
func TableDeltaMergeStateSQL(base, posdelGlob, upsertsGlob, basePath string) string {
	return TableDeltaStateSQL(base, posdelGlob, upsertsGlob, basePath, "")
}

// TableDeltaFollowGlobs returns the patterns TableDeltaFollowStateSQL reads
// the chain through: TableDeltaGlobs widened to ALSO match the table's own
// .parquet file (#1918).
//
// A following view is read across many snapshots, and a table can have a
// chain in one and none in the next (a refresh or a full backup with table
// deltas off rewrites it bare). DuckDB refuses a glob that matches nothing,
// and it offers no way around that (verified against DuckDB 1.4.5: a list of
// globs fails when one entry matches nothing, an empty list is refused, a
// table function cannot take a subquery, read_parquet has no option for it).
// So the pattern matches a file that is always there, the base, and the name
// filter drops its rows again.
//
// The six character classes spell "parque" or six digits, and the last class
// is the base's final "t" or the suffix's last letter, so the pattern admits
// the base, the chain's plain and range pairs, and nothing else a snapshot
// holds: not the other suffix, not a .tmp a compaction stages.
func TableDeltaFollowGlobs(basePath string) (posdel, upserts string) {
	head := escapeGlob(strings.TrimSuffix(basePath, ".parquet")) + "."
	for _, c := range "parque" {
		head += "[0-9" + string(c) + "]"
	}
	head += "*"
	last := func(suffix string) string { return "[t" + suffix[len(suffix)-1:] + "]" }
	return head + last(TableDeltaPosdelSuffix), head + last(TableDeltaUpsertsSuffix)
}

// TableDeltaFollowStateSQL is TableDeltaStateSQL for globs from
// TableDeltaFollowGlobs: the same state when the table has a chain, and the
// base alone when it has none (#1918).
//
// Two things make that hold. With no chain beside it, the base is the only
// file the globs match, so the technical columns do not exist in what they
// read: each read is padded with an empty relation that declares them, so the
// SQL binds and the chain legs contribute no rows. And the base's own columns
// now reach the posdel read through union_by_name, so a table with a column
// of its own named "pos" can change that column's type there: the position is
// cast back to BIGINT, which is what the base's row numbers are compared as.
// The cast only ever sees posdel rows, because the name filter runs first.
//
// The posdel read does NOT use union_by_name, unlike the upserts read: with
// it, a table column named "pos" of a type BIGINT cannot be cast to (DATE,
// TIMESTAMP, BLOB) became the read's type and failed every query with a dead
// row. Without it, the read takes its columns from the first file in name
// order, which DuckDB sorts (verified on 1.4.5 and 1.5.5 over an unsorted
// directory), and a pair's digits sort before the base's "parquet", so that
// is a .posdel whenever the chain has one; the name filter then keeps the base
// from being opened at all. The residual is a sibling table literally named
// "<table>.000000" (or any name of six digits): its file sorts first, and with
// no "pos" column of its own the dead rows would read as none, without an
// error.
func TableDeltaFollowStateSQL(base, posdelGlob, upsertsGlob, basePath, replace string) string {
	upserts := fmt.Sprintf("SELECT * FROM read_parquet(%s, filename=true, union_by_name=true) WHERE %s "+
		"UNION ALL BY NAME SELECT NULL::VARCHAR AS \"%s\", NULL::VARCHAR AS \"%s\" WHERE false",
		upsertsGlob, TableDeltaNameFilter(basePath, TableDeltaUpsertsSuffix), TableDeltaPKColumn, TableDeltaOpColumn)
	dead := fmt.Sprintf("SELECT CAST(\"%s\" AS BIGINT) FROM (SELECT * FROM read_parquet(%s, filename=true) WHERE %s "+
		"UNION ALL BY NAME SELECT NULL::BIGINT AS \"%s\" WHERE false) WHERE \"%s\" IS NOT NULL",
		TableDeltaPosColumn, posdelGlob, TableDeltaNameFilter(basePath, TableDeltaPosdelSuffix), TableDeltaPosColumn, TableDeltaPosColumn)
	return tableDeltaStateSQL(base, upserts, dead, replace)
}

// tableDeltaStateSQL assembles the state from its two chain reads: upserts
// selects every row of the chain's .upserts files with a filename column, and
// dead selects the dead row numbers.
//
// The newest version of each key is read through TableDeltaLatestSQL, the
// join, for the views too (#2210): the window this used before held every
// upsert of the chain, every column, in one sort that cannot spill, so past
// the SQL worker's memory a statement failed whatever disk it had. Measured
// with this SQL on DuckDB 1.4.5 over a sysbench-tpcc snapshot (stock, 20 M
// rows with 4 M upserts waiting; order_line, 60 M with 8.5 M), 2 threads,
// five statements (a lookup and a total on each table, a three-table join),
// each process's peak memory read from the OS: with a temp directory the join
// answered 5 of 5 at 2 GB and at 1 GB, the window 1 of 5 at 2 GB, with the
// same rows wherever both answered, and the join's process peaked at 2.2 GB
// where the window's reached 2.3 GB. Without a temp directory the join
// answered 4 of 5 at 2 GB, every one the window answered among them. The
// cost: a lookup of a row the chain never touched no longer skips the chain
// (the window let the filter reach the .upserts statistics), 0.75 s to 4.7 s
// in that run, and the .upserts files are read twice, which over s3:// may
// be two downloads.
//
// Its keys are compared as their bytes, whatever the session's default
// collation: the console's SQL sandbox runs under a case-folding default
// (nocase since #2532, nocase.icu_noaccent before it; #2038, #2083), which
// would otherwise fold two keys that differ only in case into one and drop a
// row, silently.
func tableDeltaStateSQL(base, upserts, dead, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	return fmt.Sprintf("WITH bintrail_latest AS (%s) "+
		"SELECT %s FROM (%s "+
		"UNION ALL BY NAME SELECT * EXCLUDE (\"%s\", \"%s\") FROM bintrail_latest WHERE \"%s\" = '%s')",
		TableDeltaLatestSQL(upserts), star, baseMinusDeadSQL(base, dead),
		TableDeltaPKColumn, TableDeltaOpColumn, TableDeltaOpColumn, TableDeltaOpUpsert)
}

// posdelPositionsSQL selects the dead row numbers of one .posdel file, given
// as a SQL expression for its path.
func posdelPositionsSQL(posdel string) string {
	return fmt.Sprintf("SELECT \"%s\" FROM read_parquet(%s) WHERE \"%s\" IS NOT NULL", TableDeltaPosColumn, posdel, TableDeltaPosColumn)
}

// baseMinusDeadSQL selects the rows of the table file at base (a SQL
// expression for its path) that dead does not list. dead is a SELECT of one
// column of an integer type, the dead row numbers, as both writers of a
// .posdel write them (BIGINT); a column of another type (a DOUBLE, a
// DECIMAL) does not bind, where NOT IN compared it. A NULL, a negative
// number or a number past the file's last row removes nothing, and a number
// listed twice removes its row once.
//
// The dead rows are folded into one 64-bit mask per block of 64 row numbers,
// and each row of the file looks up its block's mask and tests its bit
// (#2237). The form this replaced, `file_row_number NOT IN (dead)`, probed a
// hash table of every dead row once per row of the file, and its cost
// doubled and halved with the size of the list: just under a power of two
// (2^19, 2^20, 2^21 rows...) it took twice what it took just over one,
// consistent with the join's table being half full on one side and a quarter
// full on the other. A table drifted across those sizes as its changes
// accumulated. The masks number at most a 64th of the file's rows however
// many are dead, so that table stops growing.
//
// Measured through TableDeltaOnePairStateSQL on DuckDB 1.4.5 over a file of
// 20 M rows on one machine, 2 threads, a sum of one column over the whole
// table, from 1,000 dead rows to 4.2 M. Dead rows picked at random: 241 ms
// to 345 ms, where NOT IN took 214 ms to 865 ms and went from 319 ms to
// 608 ms within one doubling of the list. Dead rows that sit together (the
// file's last rows, runs of 128, most of them in a twentieth of the file)
// fill fewer masks: 237 ms to 332 ms, against 207 ms to 699 ms. Under about
// 4,000 dead rows this form is the slower one whatever their layout, by some
// 30 ms on that table; past that it loses only to the cheap side of each
// doubling, with dead rows spread at random, by under 10 % (twice that on
// DuckDB 1.5.6, which a downloaded views file runs on). A lookup of one row
// costs the same either way up to a million dead rows and less past that.
// Not measured: a host that is also capturing.
//
// Every name the statement adds starts with bintrail_ and is qualified, and
// only the file's own columns are selected, so a table with a column of any
// of these names reads as itself.
func baseMinusDeadSQL(base, dead string) string { return baseMinusDeadWhereSQL(base, dead, "") }

// baseMinusDeadWhereSQL is baseMinusDeadSQL over the base rows that also
// match where, a predicate on bintrail_b ("" for every row).
func baseMinusDeadWhereSQL(base, dead, where string) string {
	cond := "bintrail_dead.bintrail_mask IS NULL OR (bintrail_dead.bintrail_mask >> (bintrail_b.file_row_number & 63)::UBIGINT) & 1 = 0"
	if where != "" {
		cond = where + " AND (" + cond + ")"
	}
	return fmt.Sprintf("SELECT bintrail_b.* EXCLUDE (file_row_number) FROM read_parquet(%s, file_row_number=true) AS bintrail_b "+
		"LEFT JOIN (SELECT bintrail_p >> 6 AS bintrail_block, bit_or(1::UBIGINT << (bintrail_p & 63)::UBIGINT) AS bintrail_mask "+
		"FROM (%s) AS bintrail_d(bintrail_p) GROUP BY 1) AS bintrail_dead "+
		"ON (bintrail_b.file_row_number >> 6) = bintrail_dead.bintrail_block "+
		"WHERE %s",
		base, dead, cond)
}

// TableDeltaOnePairStateSQL is TableDeltaStateSQL for a chain that is exactly
// ONE pair, or for the one pair a whole chain was merged into (its resolved
// pair, FindResolvedTableDelta), named by its two files: the base minus the
// pair's dead row numbers, plus the pair's rows that are not tombstones
// (#2231). It returns the rows TableDeltaStateSQL returns over the same
// pair, without that function's aggregate and join: a key appears at most
// once in one pair (the invariant TableDeltaLatestSQL states and every
// writer keeps), so every row of the pair already is the newest version of
// its key, and there is nothing to choose between.
//
// What the join costs, measured over one pair read both ways (a 20 M row
// table, 1.03 M changed rows; DuckDB 1.4.5, 2 threads, 2 GB): a count and a
// sum over one column took 423 ms through the join and 323 ms without it, a
// lookup by key 80 ms and 31 ms. A refresh writes each window as a pair of
// its own, so a chain of one is the empty pair a rewrite or a full backup
// leaves, or the first pair of a chain a refresh started beside a table that
// had none; a longer chain is read this way through its resolved pair, which
// the watch daemon merges after each refresh.
//
// For ONE pair only. Over two it would return every version of a key the two
// share, and bring back a row one pair inserts and the next deletes; a caller
// that cannot count the chain's pairs when it writes the SQL (a view that
// follows the newest snapshot, a glob) reads through TableDeltaStateSQL or
// TableDeltaFollowStateSQL. Over a pair no writer of this package produced
// the two can differ: a key written twice shows each version in both, but a
// row whose key is NULL is returned here and lost in the join.
//
// base, posdel and upserts are SQL expressions for the three paths; replace
// is TableDeltaStateSQL's. No file name is read, so nothing here depends on
// how the pair is named, and no key is compared, so the session's collation
// cannot fold two of them. `pos IS NOT NULL` for the reason given there.
func TableDeltaOnePairStateSQL(base, posdel, upserts, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	return fmt.Sprintf("SELECT %s FROM (%s "+
		"UNION ALL BY NAME SELECT * EXCLUDE (\"%s\", \"%s\") FROM read_parquet(%s) WHERE \"%s\" = '%s')",
		star, baseMinusDeadSQL(base, posdelPositionsSQL(posdel)),
		TableDeltaPKColumn, TableDeltaOpColumn, upserts, TableDeltaOpColumn, TableDeltaOpUpsert)
}

// TableDeltaOnePairNoDeadStateSQL is TableDeltaOnePairStateSQL for a pair
// whose posdel held no row when the views were generated
// (ReadTableDeltaPosdelFooter, #2478): the base as it is, plus the pair's rows
// that are not tombstones. Without dead rows to remove, the base minus them
// is the base, and the file_row_number join that would remove them adds up
// to the cost of a second base read (measured over a 60 M row table, DuckDB
// 1.4.5, 4 threads: a GROUP BY over the whole table took 0.43 s through the
// join with an empty posdel, 0.27 s without it, in-statement count included,
// and 0.27 s over the base alone; a narrow range read 0.045 s, 0.024 s and
// 0.022 s). A tombstone in the pair is dropped by the filter as before: with
// the posdel empty, this returns exactly the rows the join form returns.
//
// The posdel is still read, for its row count only: a pair replaced under
// the same name between the footer read and this statement (a resolved pair
// that was not this chain's, reconstruct.ResolveTableDelta) can bring dead
// rows, and reading the base whole beside its upserts would then show rows
// the pair says are gone. The count fails the statement instead. DuckDB
// answers count(*) of a Parquet file from its footer. The WHERE is what
// makes DuckDB evaluate it: a column nothing reads is pruned with its
// expression, error() included.
func TableDeltaOnePairNoDeadStateSQL(base, posdel, upserts, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	return fmt.Sprintf("SELECT %s FROM (SELECT bintrail_b.* FROM read_parquet(%s) AS bintrail_b, "+
		"(SELECT CASE WHEN count(*) = 0 THEN 1 ELSE error('%s') END FROM read_parquet(%s)) AS bintrail_nodead(bintrail_ok) WHERE bintrail_nodead.bintrail_ok = 1 "+
		"UNION ALL BY NAME SELECT * EXCLUDE (\"%s\", \"%s\") FROM read_parquet(%s) WHERE \"%s\" = '%s')",
		star, base, TableDeltaPosdelChangedError, posdel,
		TableDeltaPKColumn, TableDeltaOpColumn, upserts, TableDeltaOpColumn, TableDeltaOpUpsert)
}

// TableDeltaOnePairNoRowsStateSQL is TableDeltaOnePairNoDeadStateSQL for a
// pair that held no row at all when the views were generated (#3744,
// TableDeltaPairAddsNothing): the base as it is. With nothing to remove and
// nothing to add the state is the base's rows, and the UNION ALL with an
// upserts file of no row is what keeps DuckDB from answering a count(*) from
// the base's footer: over a file of 20 M rows (DuckDB 1.5.6, 2 threads) a
// count took 94 ms through the union, 12 ms like this and 2 ms over the file
// alone. The 10 ms left is the check below: a filter, even one that is the
// same for every row, sends the count through a scan of no column.
//
// Both files are still read, for their row counts only, and for the reason
// TableDeltaOnePairNoDeadStateSQL gives: a pair replaced under the same name
// since its footers were read can bring rows, and the base alone would then
// be the table as it was. Either count fails the statement instead. DuckDB
// answers each from the file's footer.
//
// The upserts file's columns are not in the result. TableDeltaPairAddsNothing
// is what makes that the same result for the pair as it was read: it refuses
// one whose upserts hold a column the base lacks, or one of another type,
// either of which the union would have shown. The check in the statement
// counts rows only: a pair replaced by another of no row and other columns
// is read as the base.
func TableDeltaOnePairNoRowsStateSQL(base, posdel, upserts, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	check := "(SELECT CASE WHEN count(*) = 0 THEN true ELSE error('" + TableDeltaPosdelChangedError + "') END FROM read_parquet(%s))"
	return fmt.Sprintf("SELECT %s FROM read_parquet(%s) WHERE "+check+" AND "+check, star, base, posdel, upserts)
}

// TableDeltaPairAddsNothing says whether the pair whose upserts file is at
// the local path upserts, known to have an empty posdel, leaves the state of
// the table file at base exactly the base (#3744): the base holds a row, the
// upserts file holds none, and every column it has besides the two a delta
// adds is a column of the base, of the same type and one value per row in
// both. An upserts file with a column the base lacks (a pair written after
// the source gained one) adds that column to the state through the union
// even with no row, so such a pair is not one that adds nothing. Names are
// compared as their bytes, where the union folds case: two files that spell
// a column in two cases keep the union. Only the two footers are read.
//
// The answer is kept for as long as both files have the size and the
// modification time they had: this is asked once per statement and per table
// it reads, and the footer of a large table file is not small. Measured
// through the MySQL port on a table file of 50 M rows, reading it for every
// statement added 8 ms to a lookup by key (45 ms to 53 ms). A file replaced
// under its name by one of the same size within the clock's resolution would
// be answered for as the file before it; the check the statement makes
// (TableDeltaOnePairNoRowsStateSQL) still counts its rows.
func TableDeltaPairAddsNothing(base, upserts string) (bool, error) {
	var key pairAddsNothingKey
	for i, p := range []string{base, upserts} {
		fi, err := os.Stat(p)
		if err != nil {
			return false, err
		}
		key[i] = fileStamp{path: p, size: fi.Size(), mod: fi.ModTime().UnixNano()}
	}
	pairAddsNothingMemo.Lock()
	got, ok := pairAddsNothingMemo.m[key]
	pairAddsNothingMemo.Unlock()
	if ok {
		return got, nil
	}
	got, err := tableDeltaPairAddsNothing(base, upserts)
	if err != nil {
		return false, err
	}
	pairAddsNothingMemo.Lock()
	// A bound, not a policy: the keys of files that are gone are never
	// asked for again, so they are dropped all at once.
	if len(pairAddsNothingMemo.m) >= pairAddsNothingMemoMax {
		clear(pairAddsNothingMemo.m)
	}
	pairAddsNothingMemo.m[key] = got
	pairAddsNothingMemo.Unlock()
	return got, nil
}

// fileStamp is a local file as TableDeltaPairAddsNothing tells it from the
// one that was at its path before.
type fileStamp struct {
	path string
	size int64
	mod  int64
}

// pairAddsNothingKey is a table file and the upserts file of its pair.
type pairAddsNothingKey [2]fileStamp

const pairAddsNothingMemoMax = 4096

var pairAddsNothingMemo = struct {
	sync.Mutex
	m map[pairAddsNothingKey]bool
}{m: map[pairAddsNothingKey]bool{}}

// tableDeltaPairAddsNothing is TableDeltaPairAddsNothing from the two files'
// footers.
func tableDeltaPairAddsNothing(base, upserts string) (bool, error) {
	uf, err := openParquetFooter(upserts)
	if err != nil {
		return false, err
	}
	if uf.NumRows() != 0 {
		return false, nil
	}
	// As ReadTableDeltaPosdelFooter: the file's count and its row groups'
	// must agree before the file is taken for empty.
	for _, rg := range uf.Metadata().RowGroups {
		if rg.NumRows != 0 {
			return false, nil
		}
	}
	bf, err := openParquetFooter(base)
	if err != nil {
		return false, err
	}
	// A base of no row gains nothing from being read alone, and the check
	// TableDeltaOnePairNoRowsStateSQL makes in the statement is a filter on
	// the base's rows: over none of them nothing obliges DuckDB to evaluate
	// it.
	if bf.NumRows() == 0 {
		return false, nil
	}
	// A column is the same in both files when it is one value per row (a
	// repeated leaf reads as a list) of one type.
	shape := func(f parquet.Field) string {
		if f.Repeated() {
			return "repeated " + f.Type().String()
		}
		return f.Type().String()
	}
	types := map[string]string{}
	for _, f := range bf.Schema().Fields() {
		if !f.Leaf() {
			return false, nil
		}
		types[f.Name()] = shape(f)
	}
	for _, f := range uf.Schema().Fields() {
		name := f.Name()
		if name == TableDeltaPKColumn || name == TableDeltaOpColumn {
			continue
		}
		if !f.Leaf() {
			return false, nil
		}
		if typ, ok := types[name]; !ok || typ != shape(f) {
			return false, nil
		}
	}
	return true, nil
}

// TableDeltaDeadRange bounds every dead row number of a posdel: Lo is the
// smallest, Hi the largest, both included.
type TableDeltaDeadRange struct{ Lo, Hi int64 }

// TableDeltaOnePairRangeStateSQL is TableDeltaOnePairStateSQL for a pair whose
// dead row numbers all lie in r (#2478): the base rows before r.Lo and after
// r.Hi are read as they are, and only the rows in r go through the dead-row
// join. A table whose recent rows change (an order line delivered, an order
// closed) keeps its dead rows near the end of its file, so most of the base
// skips the join: measured over a 60 M row table with 374 k dead rows in its
// last 3 M (DuckDB 1.4.5, 4 threads), a GROUP BY over the whole table took
// 0.60 s through the join, 0.37 s like this, 0.28 s over the base alone.
//
// Two reads of the base, not one with `< Lo OR > Hi`: on DuckDB 1.4.5 an OR
// of two file_row_number ranges did not skip row groups the way one range
// does (measured: 0.49 s against 0.37 s on the same table).
//
// The posdel's row-group statistics are checked again inside the statement,
// from parquet_metadata, in the same read as its positions: a pair replaced
// under the same name since the range was read (TableDeltaOnePairNoDeadStateSQL
// says when) with a dead row outside r fails the statement (with
// TableDeltaPosdelChangedError for an INT64 posdel) instead of showing that
// row. A row group that holds rows and no statistics fails it too: nothing
// then bounds its positions. An empty row group is skipped, as
// ReadTableDeltaPosdelFooter skips it. The WHERE on bintrail_ok keeps DuckDB
// from pruning the check, as in TableDeltaOnePairNoDeadStateSQL. That the
// check also runs when a LIMIT is filled by the plain reads first, or no row
// of the stretch matches, is DuckDB building the join's dead side anyway:
// behaviour, not contract, pinned by
// TestStateView_deadRowOutsideTheRangeFailsTheStatement.
func TableDeltaOnePairRangeStateSQL(base, posdel, upserts string, r TableDeltaDeadRange, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	pos := `"` + TableDeltaPosColumn + `"`
	dead := fmt.Sprintf("SELECT %[1]s FROM read_parquet(%[2]s), "+
		"(SELECT CASE WHEN bool_and(row_group_num_rows = 0 OR (stats_min_value IS NOT NULL AND stats_max_value IS NOT NULL "+
		"AND stats_min_value::BIGINT >= %[3]d AND stats_max_value::BIGINT <= %[4]d)) IS NOT FALSE "+
		"THEN 1 ELSE error('%[5]s') END FROM parquet_metadata(%[2]s)) AS bintrail_range(bintrail_ok) "+
		"WHERE bintrail_range.bintrail_ok = 1 AND %[1]s IS NOT NULL",
		pos, posdel, r.Lo, r.Hi, TableDeltaPosdelChangedError)
	plain := func(cmp string) string {
		return fmt.Sprintf("SELECT * EXCLUDE (file_row_number) FROM read_parquet(%s, file_row_number=true) WHERE file_row_number %s", base, cmp)
	}
	return fmt.Sprintf("SELECT %s FROM (%s UNION ALL BY NAME %s UNION ALL BY NAME %s "+
		"UNION ALL BY NAME SELECT * EXCLUDE (\"%s\", \"%s\") FROM read_parquet(%s) WHERE \"%s\" = '%s')",
		star, plain(fmt.Sprintf("< %d", r.Lo)), plain(fmt.Sprintf("> %d", r.Hi)),
		baseMinusDeadWhereSQL(base, dead, fmt.Sprintf("bintrail_b.file_row_number BETWEEN %d AND %d", r.Lo, r.Hi)),
		TableDeltaPKColumn, TableDeltaOpColumn, upserts, TableDeltaOpColumn, TableDeltaOpUpsert)
}

// TableDeltaPosdelChangedError is the error a statement fails with when a
// pair's dead rows are not, by the time it runs, what its views were
// generated from: some where none were read (TableDeltaOnePairNoDeadStateSQL),
// or some outside the range that was read (TableDeltaOnePairRangeStateSQL).
// Running the statement again generates its views from the files as they
// are then.
const TableDeltaPosdelChangedError = "the changes of a table were replaced while this statement was being prepared; run it again"

// TableDeltaPosdelFooter is what a posdel's footer says about its dead rows.
type TableDeltaPosdelFooter struct {
	// Rows is the file's row count from its footer, raised to 1 when that
	// count is 0 but a row group holds rows: it is 0 only when the file's
	// count and every row group's agree on it.
	Rows int64
	// Range bounds every position, from the row groups' statistics; nil
	// when a row group that holds rows gives no 8-byte MinValue and
	// MaxValue for a single INT64 column (a NULL-only group, a writer that
	// wrote none, or positions of another type).
	Range *TableDeltaDeadRange
}

// ReadTableDeltaPosdelFooter reads the footer of the local posdel file at path
// (#2478). An error is returned for a file that is not there or not Parquet,
// never an empty footer: a caller that took it for empty would show rows the
// pair says are gone.
func ReadTableDeltaPosdelFooter(path string) (TableDeltaPosdelFooter, error) {
	pf, err := openParquetFooter(path)
	if err != nil {
		return TableDeltaPosdelFooter{}, err
	}
	var out TableDeltaPosdelFooter
	out.Rows = pf.NumRows()
	var r *TableDeltaDeadRange
	ranged := true
	for _, rg := range pf.Metadata().RowGroups {
		if rg.NumRows == 0 {
			continue
		}
		// The file's count and its row groups' must agree: a footer whose
		// total says 0 over row groups that hold rows is not taken for empty.
		out.Rows = max(out.Rows, 1)
		lo, hi, ok := int64ChunkBounds(rg.Columns)
		if !ok {
			ranged = false
			continue
		}
		if r == nil {
			r = &TableDeltaDeadRange{Lo: lo, Hi: hi}
		}
		r.Lo, r.Hi = min(r.Lo, lo), max(r.Hi, hi)
	}
	if ranged && r != nil {
		out.Range = r
	}
	return out, nil
}

// int64ChunkBounds is the min and max a posdel's one column records in one
// row group, when it is an INT64 column with both.
func int64ChunkBounds(cols []format.ColumnChunk) (lo, hi int64, ok bool) {
	if len(cols) != 1 || cols[0].MetaData.Type != format.Int64 {
		return 0, 0, false
	}
	st := cols[0].MetaData.Statistics
	// MinValue and MaxValue only, not the deprecated Min and Max: they are
	// what the in-statement check reads (parquet_metadata's
	// stats_min_value and stats_max_value), and a range the check cannot
	// confirm would fail every statement on the table.
	minB, maxB := st.MinValue, st.MaxValue
	if len(minB) != 8 || len(maxB) != 8 {
		return 0, 0, false
	}
	return int64(binary.LittleEndian.Uint64(minB)), int64(binary.LittleEndian.Uint64(maxB)), true
}

// TableFileRows is how many rows the local Parquet file at path holds, from
// its footer.
func TableFileRows(path string) (int64, error) {
	pf, err := openParquetFooter(path)
	if err != nil {
		return 0, err
	}
	return pf.NumRows(), nil
}

// openParquetFooter opens the local Parquet file at path for its footer only:
// no page index, no bloom filters.
func openParquetFooter(path string) (*parquet.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, info.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return nil, fmt.Errorf("read the footer of %s: %w", path, err)
	}
	return pf, nil
}

// LegacyTableDeltaStateSQL is TableDeltaStateSQL for a v0.83.0 pair: the base
// minus its dead row numbers, plus the one upserts file. Kept so a snapshot
// written before the upgrade can still be described while it is retained; a
// refresh never extends such a pair.
func LegacyTableDeltaStateSQL(base, posdel, upserts, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	return fmt.Sprintf("SELECT %s FROM (%s "+
		"UNION ALL BY NAME SELECT * FROM read_parquet(%s))",
		star, baseMinusDeadSQL(base, posdelPositionsSQL(posdel)), upserts)
}

// SnapshotTableDeltas returns which tables of ONE snapshot have a delta beside
// them, keyed by the path (or s3:// URL) of the table's base .parquet file.
// snapshotDir is the snapshot's own directory, local or s3://.
//
// One listing for the whole snapshot rather than a probe per table: over S3
// every probe is a round trip, and the caller (`bintrail views`) asks about
// every table at once. Half a pair anywhere is ErrHalfTableDelta.
func SnapshotTableDeltas(ctx context.Context, snapshotDir string) (map[string]bool, error) {
	chains, err := SnapshotTableDeltaChains(ctx, snapshotDir)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(chains))
	for base := range chains {
		out[base] = true
	}
	return out, nil
}

// SnapshotTableDeltaChains is SnapshotTableDeltas with the chains themselves.
func SnapshotTableDeltaChains(ctx context.Context, snapshotDir string) (map[string]*TableDeltaChain, error) {
	var byDir map[string][]string
	var err error
	if strings.HasPrefix(snapshotDir, "s3://") {
		byDir, err = s3SnapshotDeltaNames(ctx, strings.TrimRight(snapshotDir, "/"))
	} else {
		byDir, err = localSnapshotDeltaNames(snapshotDir)
	}
	if err != nil {
		return nil, fmt.Errorf("list the table deltas of %s: %w", snapshotDir, err)
	}
	out := map[string]*TableDeltaChain{}
	var damaged []string
	for dir, names := range byDir {
		chains, err := MarkTableDeltaFiles(dir, names)
		var half *HalfTableDeltaError
		if errors.As(err, &half) {
			damaged = append(damaged, half.Bases...)
			continue
		}
		if err != nil {
			return nil, err
		}
		for base, c := range chains {
			out[base] = c
		}
	}
	if len(damaged) > 0 {
		sort.Strings(damaged)
		return nil, &HalfTableDeltaError{Bases: damaged}
	}
	return out, nil
}

func localSnapshotDeltaNames(snapshotDir string) (map[string][]string, error) {
	schemas, err := os.ReadDir(snapshotDir)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, sd := range schemas {
		if !sd.IsDir() {
			continue
		}
		dir := filepath.Join(snapshotDir, sd.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			if f.IsDir() {
				continue
			}
			if _, _, _, ok := ParseTableDeltaName(f.Name()); ok {
				out[dir] = append(out[dir], f.Name())
			}
		}
	}
	return out, nil
}

func s3SnapshotDeltaNames(ctx context.Context, snapshotURL string) (map[string][]string, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	defer db.Close()
	if err := duckdbutil.LoadHTTPFS(ctx, db); err != nil {
		return nil, fmt.Errorf("load httpfs extension: %w", err)
	}
	if err := duckdbutil.EnableS3CredentialChainFor(ctx, db, "", snapshotURL); err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, suffix := range []string{TableDeltaPosdelSuffix, TableDeltaUpsertsSuffix} {
		q := fmt.Sprintf("SELECT file FROM glob('%s')", strings.ReplaceAll(escapeGlob(snapshotURL)+"/*/*"+suffix, "'", "''"))
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var f string
			if err := rows.Scan(&f); err != nil {
				rows.Close()
				return nil, err
			}
			i := strings.LastIndexByte(f, '/')
			out[f[:i]] = append(out[f[:i]], f[i+1:])
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

// TableDeltaReservedColumns are the column names a table delta needs for
// itself: the two technical columns, and the two DuckDB synthesises for the
// state SQL (file_row_number over the base, filename over the chain). A table
// with a column under any of them is published without a delta.
var TableDeltaReservedColumns = []string{TableDeltaPKColumn, TableDeltaOpColumn, "file_row_number", "filename"}

// TableDeltaColumns is a .upserts file's schema: the table's columns followed
// by the two technical ones. A table that already has a column under either
// reserved name (TableDeltaReservedColumns) is refused: the reader partitions
// on bintrail_pk and orders by filename, so a table column under either name
// would make the state wrong without an error.
func TableDeltaColumns(cols []Column) ([]Column, error) {
	for _, c := range cols {
		for _, reserved := range TableDeltaReservedColumns {
			if strings.EqualFold(c.Name, reserved) {
				return nil, fmt.Errorf("the table has a column named %s, which a table delta reserves", c.Name)
			}
		}
	}
	tech, err := ParseSchemaText("CREATE TABLE `delta` (\n  `" + TableDeltaPKColumn + "` varchar(512) NOT NULL,\n  `" +
		TableDeltaOpColumn + "` char(1) NOT NULL\n);")
	if err != nil {
		return nil, fmt.Errorf("internal: table delta technical columns: %w", err)
	}
	out := make([]Column, 0, len(cols)+2)
	out = append(out, cols...)
	return append(out, tech...), nil
}

// PosdelColumns is the one-column schema of a .posdel file, built through the
// same parser every table schema goes through so the writer sees nothing new.
func PosdelColumns() ([]Column, error) {
	return ParseSchemaText("CREATE TABLE `posdel` (\n  `" + TableDeltaPosColumn + "` bigint NOT NULL\n);")
}

// WriteEmptyTableDeltas gives every table of a freshly written snapshot its
// sequence-0 pair, EMPTY, so a full backup taken while table deltas are on has
// the same layout as the refreshes around it: a chain that starts here.
//
// The reason is the generated DuckDB views. A view's shape (the table file
// alone, or the file with its chain) is fixed when the view is generated, and
// a view that follows the newest snapshot is read across many of them. Since
// #1733 a following view reads the chain whether or not a pair exists, so
// this matters only to views that read the file alone: those from a release
// before it, and the tables views.chainReady refuses the chain-aware body.
// Generated against a full backup with no pair, they would refuse to answer
// at the next refresh, which does write a pair, until generated again.
//
// A table whose footer cannot anchor a delta (no binlog position, no snapshot
// time, no CREATE TABLE: a PostgreSQL baseline, or one from an old build), or
// whose columns collide with the technical ones, is left without one and
// logged. That is safe: the next refresh finds no chain and starts one the
// ordinary way.
func WriteEmptyTableDeltas(snapshotDir string) error {
	schemas, err := os.ReadDir(snapshotDir)
	if err != nil {
		return err
	}
	for _, sd := range schemas {
		if !sd.IsDir() {
			continue
		}
		files, err := os.ReadDir(filepath.Join(snapshotDir, sd.Name()))
		if err != nil {
			return err
		}
		for _, f := range files {
			if f.IsDir() || !strings.HasSuffix(f.Name(), ".parquet") {
				continue
			}
			base := filepath.Join(snapshotDir, sd.Name(), f.Name())
			if err := writeEmptyTableDelta(base); err != nil {
				return fmt.Errorf("write an empty table delta beside %s: %w", base, err)
			}
		}
	}
	return nil
}

func writeEmptyTableDelta(base string) error {
	if c, err := ListTableDelta(context.Background(), base); err != nil || c != nil {
		return err // already there (a --retry run), or half a pair: say so
	}
	m, err := ReadParquetMetadata(base)
	if err != nil {
		return err
	}
	// Warn, not Info: the table leaves without a chain, so the next refresh
	// rewrites it (no anchor to resume from, or a reserved column) in full.
	if m.BinlogFile == "" || m.BinlogPos <= 0 || m.SnapshotTimestamp.IsZero() || m.CreateTableSQL == "" {
		slog.Warn("no empty table delta written: the backup file's footer cannot anchor one; the next refresh rewrites this table", "path", base)
		return nil
	}
	cols, err := ParseSchemaText(m.CreateTableSQL)
	if err != nil {
		return err
	}
	if _, err := TableDeltaColumns(cols); err != nil {
		slog.Warn("no empty table delta written: "+err.Error()+"; the table is refreshed by full rewrite", "path", base)
		return nil
	}
	fi, err := os.Stat(base)
	if err != nil {
		return err
	}
	pos := strconv.FormatInt(m.BinlogPos, 10)
	md := map[string]string{
		MetaKeySnapshotTimestamp: m.SnapshotTimestamp.UTC().Format(time.RFC3339),
		MetaKeyBinlogFile:        m.BinlogFile,
		MetaKeyBinlogPos:         pos,
		MetaKeyCreateTableSQL:    m.CreateTableSQL,
		MetaKeyDeltaChainStart:   m.SnapshotTimestamp.UTC().Format(time.RFC3339),
		MetaKeyDeltaBaseAnchor:   m.BinlogFile + ":" + pos,
		MetaKeyDeltaBaseSize:     strconv.FormatInt(fi.Size(), 10),
	}
	// The empty pair applies nothing: the state it describes IS the base's,
	// so it says who wrote that state and the event mark beside it, as the
	// base does (#2587). Without them the copy's lag, read from a table's
	// newest pair, is unknown from a full read until the first update. A
	// base that says neither (older than the keys) passes nothing on.
	if m.Producer != "" {
		md[MetaKeySnapshotProducer] = m.Producer
	}
	if m.EventMark != "" {
		md[MetaKeyEventMark] = m.EventMark
	}
	// And what the base says of its added columns' values (#3836): the next
	// update reads it from the chain's newest pair.
	if m.AddedValuesChecked {
		md[MetaKeyAddedValuesChecked] = "1"
	}
	// The empty pair applies nothing, so the state's rows are the base's
	// (#2505): the first window's arithmetic starts from this count.
	if rows, err := TableFileRows(base); err == nil {
		md[MetaKeyDeltaRows] = strconv.FormatInt(rows, 10)
	} else {
		slog.Warn("empty table delta written without the base's row count; the refresh's arithmetic starts at the next rewrite", "path", base, "error", err)
	}
	return WriteTableDeltaPair(base, 0, cols, md, nil, nil)
}

// WriteTableDeltaPair writes the pair of sequence seq beside base, with the
// given dead positions (ascending) and upsert rows (text values in the order
// of TableDeltaColumns(cols), with their null flags). On any error both files
// are removed: half a pair is worse than none.
func WriteTableDeltaPair(base string, seq int, cols []Column, md map[string]string, dead []int64, upserts func(emit func([]string, []bool) error) error) (retErr error) {
	if seq < 0 || seq > TableDeltaMaxSeq {
		return fmt.Errorf("table delta sequence %d is out of range", seq)
	}
	md = WithDeltaSeq(md, seq)
	upsCols, err := TableDeltaColumns(cols)
	if err != nil {
		return err
	}
	posdel, upsPath := TableDeltaPaths(base, seq)
	defer func() {
		if retErr != nil {
			os.Remove(posdel)
			os.Remove(upsPath)
		}
	}()
	if _, err := WritePosdel(posdel, md, dead); err != nil {
		return err
	}
	uw, err := NewWriter(upsPath, upsCols, WriterConfig{Compression: "zstd", RowGroupSize: DefaultRowGroupSize, Metadata: md})
	if err != nil {
		return err
	}
	if upserts != nil {
		if err := upserts(uw.WriteRow); err != nil {
			uw.Close()
			return err
		}
	}
	return uw.Close()
}

// WritePosdel writes a .posdel file at path with the given dead positions,
// which must be ascending and distinct, and returns how many it wrote. md
// should already carry the sequence (WithDeltaSeq).
func WritePosdel(path string, md map[string]string, dead []int64) (n int64, retErr error) {
	posCols, err := PosdelColumns()
	if err != nil {
		return 0, fmt.Errorf("internal: posdel schema: %w", err)
	}
	pw, err := NewWriter(path, posCols, WriterConfig{Compression: "zstd", RowGroupSize: DefaultRowGroupSize, Metadata: md})
	if err != nil {
		return 0, fmt.Errorf("create table delta %s: %w", path, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = pw.Close()
		}
		if retErr != nil {
			os.Remove(path)
		}
	}()
	last := int64(-1)
	for _, p := range dead {
		if p <= last {
			return 0, fmt.Errorf("internal: dead positions out of order or repeated (%d after %d)", p, last)
		}
		last = p
		if err := pw.WriteRow([]string{strconv.FormatInt(p, 10)}, []bool{false}); err != nil {
			return 0, err
		}
		n++
	}
	closed = true
	if err := pw.Close(); err != nil {
		return 0, fmt.Errorf("close table delta %s: %w", path, err)
	}
	return n, nil
}

// WithDeltaSeqRange returns md plus the two ends of a range pair (#1723);
// md is not modified.
func WithDeltaSeqRange(md map[string]string, lo, hi int) map[string]string {
	out := WithDeltaSeq(md, hi)
	out[MetaKeyDeltaSeqLo] = strconv.Itoa(lo)
	return out
}

// WithDeltaSeq returns md plus MetaKeyDeltaSeq; md is not modified.
func WithDeltaSeq(md map[string]string, seq int) map[string]string {
	out := make(map[string]string, len(md)+1)
	for k, v := range md {
		out[k] = v
	}
	out[MetaKeyDeltaSeq] = strconv.Itoa(seq)
	return out
}

// TableTailStateSQL is a table's state with its tail (#2369) over it: the
// newest change of each key captured after the copy's cut, one row per key,
// in the .upserts layout. state is the table's published state SQL built
// with no REPLACE; replace is applied here, over both sides, so the tail's
// rows take the same casts as the published ones. tail is a SQL expression
// for the tail file's path, pk the table's key columns.
//
// The published rows of every key the tail touched are dropped, by key, and
// the tail's live rows are added: a tombstone ('d') drops its key and adds
// nothing. The tail carries the key's typed values on every row, a
// tombstone's included, so the anti-join compares typed columns. Only keys
// stored without a collation have a tail (reconstruct.NewTail: integers,
// DECIMAL's text of digits, days, microseconds, bytes): they compare the
// same under any collation, where text under the sandbox's nocase one
// would not.
func TableTailStateSQL(state, tail string, pk []string, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	keys := make([]string, len(pk))
	for i, c := range pk {
		keys[i] = `"` + strings.ReplaceAll(c, `"`, `""`) + `"`
	}
	using := strings.Join(keys, ", ")
	return fmt.Sprintf("SELECT %s FROM (SELECT bintrail_state.* FROM (%s) bintrail_state ANTI JOIN (SELECT %s FROM read_parquet(%s)) bintrail_tail USING (%s) "+
		"UNION ALL BY NAME SELECT * EXCLUDE (\"%s\", \"%s\") FROM read_parquet(%s) WHERE \"%s\" = '%s')",
		star, state, using, tail, using,
		TableDeltaPKColumn, TableDeltaOpColumn, tail, TableDeltaOpColumn, TableDeltaOpUpsert)
}

// TableTailChainStateSQL is TableTailStateSQL over a tail written as a chain
// of segments (#2495): segs are SQL expressions for their paths, oldest
// first, each holding one row per key it carries (reconstruct.Tail's
// WriteFile, then a WriteDelta per cycle). A key's row is the one in the
// newest segment that carries it.
//
// The published rows of every key any segment carries are dropped, as with
// one file; a segment's live rows are added unless a newer segment carries
// their key. Both sides are anti-joins on the typed key columns, whose build
// side is the keys of the segments after the one probed: the newest, small
// ones, never the whole chain (a GROUP BY over every key, or a window, holds
// the whole tail in memory, #2210). With one segment it is TableTailStateSQL
// to the byte; with none, the published state.
func TableTailChainStateSQL(state string, segs []string, pk []string, replace string) string {
	star := "*"
	if replace != "" {
		star = "* REPLACE (" + replace + ")"
	}
	switch len(segs) {
	case 0:
		return fmt.Sprintf("SELECT %s FROM (%s)", star, state)
	case 1:
		return TableTailStateSQL(state, segs[0], pk, replace)
	}
	keys := make([]string, len(pk))
	for i, c := range pk {
		keys[i] = `"` + strings.ReplaceAll(c, `"`, `""`) + `"`
	}
	using := strings.Join(keys, ", ")
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s FROM (SELECT bintrail_state.* FROM (%s) bintrail_state ANTI JOIN (SELECT %s FROM read_parquet([%s])) bintrail_tail USING (%s)",
		star, state, using, strings.Join(segs, ", "), using)
	for i, seg := range segs {
		fmt.Fprintf(&b, " UNION ALL BY NAME SELECT bintrail_seg.* EXCLUDE (\"%s\", \"%s\") FROM read_parquet(%s) bintrail_seg",
			TableDeltaPKColumn, TableDeltaOpColumn, seg)
		if i < len(segs)-1 {
			fmt.Fprintf(&b, " ANTI JOIN (SELECT %s FROM read_parquet([%s])) bintrail_newer USING (%s)",
				using, strings.Join(segs[i+1:], ", "), using)
		}
		fmt.Fprintf(&b, " WHERE bintrail_seg.\"%s\" = '%s'", TableDeltaOpColumn, TableDeltaOpUpsert)
	}
	b.WriteString(")")
	return b.String()
}

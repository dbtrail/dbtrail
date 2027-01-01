// Package sqlsandbox runs ONE read-only SQL statement against the Parquet copy
// in a separate child process, with hard caps, killable without touching the
// parent (#1952, slice 1).
//
// Why a child process: `bintrail-console watch` is the web console AND the
// capture plane in one process. A query that exhausts memory in that process
// is a capture outage, not a slow page. DuckDB's memory_limit bounds its
// buffer manager, not the process, and a runaway query cannot be interrupted
// from Go without cooperation. A child process can simply be killed: the
// parent sets a wall-clock deadline, and on timeout or cancel kills the
// child's whole process group. Nothing the child does can reach the parent's
// memory, file handles or DuckDB sessions.
//
// Why the session is locked (all verified on DuckDB v1.4.5, and the tests
// that pin it pass on v1.5.6, the pinned line; see lockdownStatements for
// what each setting blocks): the copy is
// plain Parquet on the index host's disk, next to credentials, other
// customers' backups and the operator's home directory. The worker opens an
// in-memory DuckDB, admits only the copy directories, turns external access
// off, turns extension autoload off, turns spilling off, installs the views
// the console already generates, and locks the configuration LAST so the
// user's SQL cannot undo any of it.
//
// Why a single SELECT with an allowlist of table functions:
// allowed_directories admits WRITES into the copy (COPY ... TO a path under
// it succeeds on 1.4.5, verified), so the statement shape is checked with
// DuckDB's own parser (json_serialize_sql) before anything runs. Only a
// SELECT-shaped statement (SELECT, FROM-first, VALUES, WITH, set operations,
// DESCRIBE, SHOW, SUMMARIZE) is admitted, and only one. And a SELECT is not
// read-only by shape alone: table functions such as enable_logging(...),
// checkpoint() or query('...') change state or run arbitrary text, and they
// run AFTER the lock (verified on 1.4.5). So every table function in the
// statement, at any depth, must be on an allowlist of readers.
//
// v1 reads a LOCAL copy. A copy that lives only on S3 is refused with
// ErrCopyNotLocal; the worker never loads httpfs or opens the network.
//
// A symbolic link planted INSIDE the copy that points outside is refused:
// since 1.5 DuckDB checks allowed_directories against where a path resolves
// (verified on 1.5.6; on 1.4.5 it compared the path text and read through
// the link, the limit this comment used to document). The parent admits a
// copy directory that is itself a link by also allowing its resolved path
// (a linked backup directory is an ordinary setup).
//
// Why the process is also bounded from outside DuckDB: memory_limit bounds
// the buffer manager, not the process (a single huge string is built outside
// it, verified), so on Linux the worker raises its own oom_score_adj to be
// the kernel's first choice ahead of the console, cells are cut at a fixed
// size, the result is counted in bytes on both sides of the pipe, and the
// runner caps how many workers run at once. Where the host hands the daemon
// a cgroup to manage, each worker also runs in a memory cgroup of its own
// (#2226, fence.go), so it reaches its own ceiling before the host runs out.
//
// Why a worker may answer more than one statement (#2084,
// Config.WorkerStatements): starting a process costs a short statement more
// than the statement does. What is kept between statements is the process
// only. Each statement still gets a DuckDB of its own, opened for it and
// closed before its result is handed back, because the lock above cannot be
// undone and a locked instance would carry one statement's limits,
// directories, views and variables into the next (verified on v1.4.5). A
// statement that is stopped (timeout, cancel, result cap, the kernel) still
// ends by its process being killed, so everything in the paragraphs above
// holds per statement exactly as it does with one process each.
//
// The parent API is Runner.Run. Slice 2 (the panel and its HTTP route) calls
// it with a Job built from the selected server's copy location and the views
// text from the same generator that serves /api/views.sql; slice 3 adds the
// permission gate and the audit emission around the call.
package sqlsandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/carrystore"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/stmtclock"
)

// WorkerCommand is the hidden subcommand the console binary registers for the
// child. The double underscore keeps it out of usage telemetry the same way
// cobra's own __complete is kept out.
const WorkerCommand = "__sql-worker"

// workerEnv marks the child process. The parent always sets it; the console's
// hidden command and the package's own test binary both read it.
const workerEnv = "BINTRAIL_SQL_SANDBOX_WORKER"

// Limits are the caps one query runs under. A zero field means "the Runner's
// default" on a Job and "the package default" on a Config.
type Limits struct {
	// Threads is DuckDB's thread count inside the worker.
	Threads int
	// MemoryLimit is DuckDB's memory budget inside the worker, e.g. "2GB".
	// Past it the worker spills to a private directory of its own, up to
	// SpillFactor times this budget (Config.SpillDir, #2210), and only past
	// that fails with an out-of-memory error.
	MemoryLimit string
	// Timeout is the wall clock for the whole child: start, views install and
	// query. Past it the process group is killed.
	Timeout time.Duration
	// MaxRows is how many result rows come back. The worker fetches one more
	// to know whether the result was cut, and reports it as Truncated.
	MaxRows int
	// MaxResultBytes bounds the encoded rows of a result held in memory: the
	// worker stops past it with ErrResultTooLarge, unless SpoolMaxBytes lets
	// the result go to a file. The parent kills a child whose whole answer
	// passes it and the room for what comes beside the rows
	// (resultEnvelopeBytes).
	MaxResultBytes int64
	// SpoolMaxBytes, when set, lets a result larger than MaxResultBytes be
	// written to a file instead of refused (Result.Spool): the worker writes
	// its rows there, one JSON array per line, and the caller reads them
	// from it as the client takes them, with the worker already gone. It
	// bounds the file; past it the result is refused as too large and the
	// file removed. Zero (the default) refuses every result past
	// MaxResultBytes, as before.
	//
	// Asked for by the statement, never taken from the Runner's limits
	// (withDefaults leaves it alone): a caller that reads only Result.Rows
	// must never be handed a spooled result, which would read as empty. It
	// has no effect unless it is larger than MaxResultBytes, and none when
	// the disk cannot take it (reserveSpool), where a result past the cap is
	// refused as before.
	SpoolMaxBytes int64
}

// DefaultLimits are the caps the issue asks for: 2 threads, 2 GB, 60 s,
// 1,000 rows. The byte cap is a defensive bound on the wire, not a product
// number: 1,000 rows of 16 KiB statement texts fit with room.
func DefaultLimits() Limits {
	// 2048MiB, not "2GB": DuckDB reads GB as decimal (1.86 GiB), and the
	// unmerged-changes line SQL on the copy scales from this is in binary
	// units, as --sql-memory is (#2210).
	return Limits{Threads: 2, MemoryLimit: "2048MiB", Timeout: 60 * time.Second, MaxRows: 1000, MaxResultBytes: 64 << 20}
}

// DefaultMaxInFlight is how many workers a Runner runs at once by default:
// two, so one heavy query and one quick one can overlap on a host that also
// captures, and no more. The per-user gate is one per user on top of this.
const DefaultMaxInFlight = 2

// MaxCellBytes is the size a single cell is cut at inside the worker. A
// longer value is truncated with a marker and counted in Result.TruncatedCells.
// The cut bounds what travels over the pipe and what the parent holds, NOT
// the worker's memory: the driver materializes the full value before the cut
// (an 800 MB repeat() still exists in the worker for a moment), and it is
// oom_score_adj, not this, that protects the host when that goes wrong. A
// cut JSON or nested value is no longer valid JSON, and the count says how
// many cells were cut, not which.
const MaxCellBytes = 1 << 20

// cellTruncatedMarker is appended to a cut cell.
const cellTruncatedMarker = " [cell cut at 1 MiB]"

func (l Limits) withDefaults(d Limits) Limits {
	if l.Threads == 0 {
		l.Threads = d.Threads
	}
	if l.MemoryLimit == "" {
		l.MemoryLimit = d.MemoryLimit
	}
	if l.Timeout == 0 {
		l.Timeout = d.Timeout
	}
	if l.MaxRows == 0 {
		l.MaxRows = d.MaxRows
	}
	if l.MaxResultBytes == 0 {
		l.MaxResultBytes = d.MaxResultBytes
	}
	return l
}

// Job is one query to run.
type Job struct {
	// User keys the one-query-at-a-time gate. Empty runs ungated.
	User string
	// KeepSlot, when set, is asked about the error a run ended with: true
	// keeps the slot, for another Run of the same caller or its Release,
	// instead of giving it to the next in line.
	KeepSlot func(error) bool
	// CopyDirs are the LOCAL directories the query may read: the archive
	// directory and the backup directory of the selected server. Every entry
	// must be an absolute local path; an s3:// location or an empty list is
	// ErrCopyNotLocal.
	CopyDirs []string
	// ViewsSQL is the views script the console generates for the same server
	// (views.Generate), installed in the worker before the query runs. It
	// must reference nothing outside CopyDirs.
	ViewsSQL string
	// ViewsFor, when set, replaces ViewsSQL (#2029): the worker parses the
	// statement first and the parent calls ViewsFor with what it names, so
	// the script can define only the views the statement reads. It runs in
	// the parent, while the worker waits, and is not called for a statement
	// the worker refuses. Its error fails the run as a WorkerError.
	ViewsFor func(Refs) (string, error)
	// SQL is the user's statement.
	SQL string
	// NoFileReaders refuses statements that read files directly (read_parquet,
	// glob, the parquet_* metadata functions, read_csv and the other readers)
	// and duckdb_views(): set for a server with hidden rules (#2529), whose
	// files under CopyDirs hold what the views leave out.
	NoFileReaders bool
	// Schema, when set, is the schema unqualified names in SQL resolve in
	// (DuckDB's search_path): the MySQL-protocol port's USE. The views put
	// each source schema's tables in a schema of that name, and events in
	// main, which DuckDB searches after the search_path, so events stays
	// reachable. A schema the views did not create (a default seeded from
	// the source DSN, a typo) leaves the default in place, so SHOW
	// DATABASES, events and anything qualified keep working; a name that
	// then fails to resolve gets a hint naming the missing schema. Empty
	// leaves DuckDB's default (main).
	Schema string
	// Session carries the connection's own settings (the MySQL-protocol
	// port's SET time_zone and SET sql_select_limit). The zero value changes
	// nothing.
	Session Session
	// Spatial is DuckDB's spatial extension for this statement (#3710). The
	// zero value: the engine's own functions only.
	Spatial SpatialExtension
	// Limits override the Runner's defaults field by field.
	Limits Limits
}

// Session is what a client connection set for itself and the statement must
// run under. The MySQL-protocol port fills it; the console's SQL card has no
// session and leaves it zero.
type Session struct {
	// TimeZone is the session time zone, as a name DuckDB's SET TimeZone
	// takes ('America/Argentina/Buenos_Aires', 'Etc/GMT-3'). Empty leaves the
	// zone the views script pins, UTC. The worker sets it AFTER the views
	// script (which sets UTC) and BEFORE the lock (after which no SET runs).
	// A name the engine refuses fails the statement as a RefusedError that
	// names it: the statement never runs under another zone.
	TimeZone string
	// MySQLClock gives the statement MySQL's NOW(), CURDATE(), UTC_TIMESTAMP()
	// and UTC_DATE() (#2611) in place of DuckDB's now(), for a caller whose
	// client writes MySQL: the MySQL port, routed or not. The SQL card's
	// reader writes the copy's dialect and keeps DuckDB's.
	MySQLClock bool
	// MySQLSpatial, with MySQLClock, says the routing port wrote the
	// statement's spatial calls as the copy's _bintrail_st_* macros (#3711):
	// they are defined for it, and DuckDB's spatial extension is loaded when
	// one of them needs it. A client that names a function of the extension
	// itself never gets it on the port.
	MySQLSpatial bool
	// MySQLText says the answer leaves as MySQL's text, on the MySQL port,
	// routed or not (#2829). Over a FLOAT or DOUBLE column MySQL prints with
	// fixed decimals or zero padding, which the copy cannot print as MySQL
	// does, a routed statement is declined (StrictStar) and one on the port
	// without routing is answered with a warning that says so. The SQL card
	// shows the copy's own values and leaves it off.
	//
	// It also asks for the bytes of a binary column (BinaryType) in one
	// form, base64 in every row, which the port turns back into the bytes
	// MySQL sends (#3733). Without it such a cell is its text when the
	// bytes are valid UTF-8 and "0x" and hexadecimal otherwise, which reads
	// well on a page and cannot be told apart by a program.
	MySQLText bool
	// SelectLimit is MySQL's sql_select_limit: the most rows a SELECT with no
	// LIMIT of its own returns. Zero is no limit. It never raises the cap:
	// at or under Limits.MaxRows the result is cut at it and NOT reported as
	// Truncated (the client asked for the cut); above MaxRows the cap rules
	// and a cut there is Truncated as always. A statement with its own
	// top-level LIMIT ignores it, as on MySQL, and so do SHOW, DESCRIBE and
	// SUMMARIZE, which are not SELECTs there.
	SelectLimit int
	// KeepJoinOrder runs the statement with the copy's join reordering off
	// (DuckDB's join_order optimizer), so its joins are made in the order
	// they are written: what MySQL does for a STRAIGHT_JOIN
	// (readrouter.KeepsJoinOrder), for every join of the statement. Through
	// the views the planner reads row counts as guesses, and on a query
	// written for its order it can pick one whose intermediate results do
	// not fit anywhere (a CH-benCHmark Q5 that filled 351 GB of spill and
	// answered in 5 s in the written order).
	KeepJoinOrder bool
	// JoinNDV turns the join check on (joinguard.go): the source's count of
	// distinct values of each column, by lowercased name, which the copy
	// does not have. Before the statement runs, its plan is read; a join
	// estimated far past its inputs has the statement planned again in the
	// order written, run in that order when that plan has none, and refused
	// with a JoinTooBigError, nothing run, when it has one too. Nil: no
	// check, as before. Only the PostgreSQL port sets it, for a connection
	// that can send a refused statement to its source. With KeepJoinOrder
	// set, only the order written is planned: a join estimated far past its
	// inputs there refuses the statement, and nothing else changes.
	//
	// A pointer, so Session stays comparable (its callers compare sessions
	// with ==): two sessions are the same only with the same counts.
	JoinNDV *JoinCounts
	// TryConnectedJoinOrder has the join check (JoinNDV) try one more order
	// before it refuses a statement whose plan is dangerous in both the
	// copy's order and the order written: the statement written again with
	// its tables in a connected order, the largest first and each next one
	// joined to those before it by a condition (joinconnected.go). It runs in
	// that order when the check finds no dangerous join there, and is refused
	// as before otherwise. Only a SELECT whose FROM is a list of tables
	// (FROM a, b, c) and whose WHERE is an AND is written again; the text is
	// the worker's alone. Only the PostgreSQL port sets it; off, nothing
	// changes.
	TryConnectedJoinOrder bool
	// JoinOrderByShape picks the statement's join order before it runs from
	// the shape of its FROM alone, with no estimate (shapeorder.go): a
	// SELECT whose FROM is a list of tables (FROM a, b, c) runs with the
	// copy's join reordering off, in the order written when that order is
	// connected already (each table has a condition with one before it),
	// and otherwise written again in a connected order (joinconnected.go),
	// the largest table first and each next one the smallest a condition
	// joins to those before it. Any other statement, or one whose rewrite
	// cannot be made, runs as without it. A statement that fails in the
	// order picked fails as it would have: it is never run again in
	// another order. Result.JoinOrderByShape says which order ran.
	//
	// KeepJoinOrder rules over it (the order written is asked for already),
	// and so does JoinNDV: the join check, which reads the source's counts,
	// picks the order when it is on, and this is not consulted. Only the
	// MySQL port sets it, for the statements its read router sends to the
	// copy; off, nothing changes.
	JoinOrderByShape bool
	// ImpliedInFilters adds, beside an OR of a WHERE or of an INNER JOIN's
	// ON whose every branch restricts one column to literals (col = 1, col
	// IN (2, 3)), the IN of all those literals (orimplied.go): implied, so
	// the answer does not change, and the copy filters the table as it
	// reads it. Only the text that runs on the copy is rewritten: before
	// the join check (JoinNDV), so it judges the plan that runs, and after
	// the join order by shape otherwise. A statement it cannot rewrite runs
	// as it is. Result.ImpliedInFilters says how many were added. Off,
	// nothing changes.
	//
	// Under the join check (JoinNDV) it also adds, after the check picks
	// the order, the filter a join with a filtered small table implies on
	// the large table it joins (semijoin.go): CH-benCHmark Q9 gets ol_i_id
	// IN (SELECT i_id FROM item WHERE i_data LIKE '%bb'). In the copy's own
	// order the filter joins the WHERE; in the order written (the check's,
	// or KeepJoinOrder's) the large table is read through a subquery in its
	// place of the FROM. The new
	// text's plan is judged by the check, and a statement it cannot rewrite
	// runs as it is. Result.SemijoinFilters says how many were added.
	ImpliedInFilters bool
	// RetryOutOfMemoryInWrittenOrder runs a statement that failed with the
	// engine's out of memory error in the copy's own join order once more
	// in the order written, in the same slot and within what is left of its
	// time, before the error is returned (oomretry.go): Result says so with
	// WrittenOrderRetry, and an error of both attempts is the first's
	// QueryError with WrittenOrderRetry set. Only the PostgreSQL port sets
	// it; the MySQL port and the SQL page get the engine's error as before.
	RetryOutOfMemoryInWrittenOrder bool
	// SkipCommonSubplan runs the statement with DuckDB's common_subplan
	// optimizer off. That optimizer materializes a subplan a statement reads
	// twice; over a view of the copy it wrote the whole view to disk: the
	// CH-benCHmark's Q17, which reads order_line twice, wrote 59 million rows
	// (about 3.3 GB) and took 19.8 s, and 3.4 s with it off, with the same
	// answer. Only the PostgreSQL port sets it; the MySQL port and the SQL
	// page keep it on.
	SkipCommonSubplan bool
	// PostgresRules runs the statement by PostgreSQL's rules where the
	// engine's session decides the answer (#2786), for the copy of a
	// PostgreSQL source: NULL sorts as the largest value (last ascending,
	// first descending), `/` between two integers gives an integer, and text
	// with no collation of its own compares byte by byte. Unset, the session
	// is the one written for MySQL. Division by zero is not covered: the
	// copy answers NULL where PostgreSQL fails the statement.
	PostgresRules bool
	// TrimPadded reads the views' char(n) columns without their padding
	// (views.WithPaddingTrimmed). Only the PostgreSQL port sets it: the SQL
	// page, the dashboards and a downloaded script keep the stored value.
	// Read where the views are built, so it does not travel to the worker.
	TrimPadded bool
	// PostgresNames heads a result column the statement gives no name of
	// its own the way PostgreSQL does (#2803): `count` for count(*), the
	// function's name for a call, the type's for a cast of an expression,
	// `?column?` for an operator or a constant, read from the statement's
	// parse (postgresColumnNames). A column with an alias, a bare column, and
	// every column of a statement the rule cannot read keep the engine's
	// name. Only the PostgreSQL-protocol port sets it: the SQL card shows
	// the engine's names, and the MySQL port renames the columns itself
	// (internal/shim: from the source when routed, from the statement's
	// text on <server>@copy).
	PostgresNames bool
	// MaxCells, above 0, also cuts the result at MaxCells / columns rows,
	// never under CellsFloorRows (#3286): what a result takes in the
	// caller's memory follows its cells, not its rows, once decoded and
	// written for its wire. A result cut there is Truncated, with
	// CutByCells. Only the PostgreSQL port sets it, with its row cap of
	// 200,000: a narrow report gets every row, a wide one no more than the
	// 10,000 any width had before. 0: no cut by cells.
	MaxCells       int
	CellsFloorRows int
	// ResultToFile is the caller's, not the connection's: it can send a
	// result larger than the memory cap to its client from a file
	// (Result.Spool), so the statement may run with no row cap and its
	// result may come back spooled (Limits.SpoolMaxBytes). Never sent to the
	// worker. Only the MySQL port's routed statements set it (#2575): every
	// other caller reads Result.Rows alone.
	ResultToFile bool `json:"-"`
	// BinaryResult, with ResultToFile, says the caller turns a result held
	// in memory into the binary encoding of a prepared statement's answer,
	// which holds it twice: the caller keeps less of it in memory, and the
	// rest comes from the file. Never sent to the worker.
	BinaryResult bool `json:"-"`
	// StrictStar asks for a refusal instead of an answer when the statement
	// holds a star over a table whose `SELECT *` on the copy is not MySQL's:
	// the order of its columns is not known, or MySQL returns a different set
	// of columns (#2111); and when the statement names a column the copy does
	// not hold, or reads a table whose missing columns are not known (#2123):
	// the name could bind to something else there. Set under read routing,
	// where the caller answers a refusal by sending the statement to MySQL. The browser and a port with
	// no routing leave it off and get the copy's answer. The worker never
	// sees it: the caller's ViewsFor decides, from what the statement names.
	StrictStar bool
	// HeavyOnCopy is set by read routing, with StrictStar, for a statement
	// sent as text whose plan on the source is expensive: the copy answers
	// it even where it may compute, sort or print a value otherwise than
	// MySQL (a type of a date column, a text compared or sorted, an AVG, a
	// FLOAT printed, a ROUND, a LENGTH, a DISTINCT, an UNSIGNED, a date
	// function), and Result.Waived says the first such refusal it was let
	// past. What changes which table, columns or names the statement reads
	// is refused as under StrictStar alone. Never sent to the worker.
	HeavyOnCopy bool `json:"-"`
	// Types answers, for the statement as the client sent it, whether the
	// copy must not answer because of the type of a column it names (#2133):
	// arithmetic on a date column, or a TIME or YEAR column named. Set with
	// StrictStar, by the routing layer, which holds the reading of the
	// statement the question needs (readrouter.ShapeOf: of the client's own
	// text, or of a prepared statement's template); the statement handed over
	// to run has already been written for the copy, with its arguments in
	// it. The caller's ViewsFor asks it once, with the column types of the
	// tables the statement reads. Nil under StrictStar means "not
	// known", and a statement over a table with such a column is then
	// refused.
	Types ColumnTypes
	// UnchangedWithin, when not zero, asks for a refusal instead of an answer
	// unless every table the statement reads has had no change on the source
	// since the snapshot the copy holds of it, as far as that can be known:
	// capture must be known to have read everything the source had written
	// at some moment no longer ago than this (#2085). Set under read routing
	// for a statement whose snapshot is older than the port's freshness
	// limit, with that limit: the copy's answer is then the source's as of
	// that moment, whatever the snapshot's age. Zero asks nothing, and costs
	// nothing. Like StrictStar, the worker never sees it: the caller decides,
	// from the tables the statement names.
	UnchangedWithin time.Duration
}

// ColumnTypes is the question Session.Types answers about the tables a
// statement reads, all together: dates are their DATE, DATETIME and
// TIMESTAMP columns (and those of a type that is not known), whole their
// TIME and YEAR columns, by name, and star says the statement holds a star
// (Refs). The answer is why the copy must not answer the statement, or "".
//
// NameVeto is the second question, about how the statement writes the names
// of those tables' columns (#2131): names are all of them, and the answer
// is why the copy would refuse the statement, or "". It spares the copy a
// statement it cannot run; it is not what keeps a wrong answer away.
//
// DistinctVeto is the third (#2532): safe are the columns whose DISTINCT
// values the copy counts as MySQL does (whole and exact numbers), other all the
// rest, and the answer is why an aggregate over DISTINCT values must not be
// answered by the copy, or "".
//
// UnixTimeVeto is the fourth (#2493): dates are the columns UNIX_TIMESTAMP
// gives MySQL's number of on the copy and notDates the rest, whole the columns
// MySQL types as a whole number, which FROM_UNIXTIME prints without a
// fraction as the copy does, and notWhole the rest.
//
// CallsNow and DateComparedColumns are about the statement alone (#2611):
// whether it calls NOW(), CURDATE(), UTC_TIMESTAMP() or UTC_DATE(), and the
// names of the columns CURDATE() and UTC_DATE() are compared with, read as
// the router reads the statement.
//
// RoundVeto is about ROUND (#2641): safe are the same columns as
// DistinctVeto's (whole and exact numbers), other all the rest, and the
// answer is why a ROUND call must not be answered by the copy, or "".
//
// DateFunctionVeto is about DATE_FORMAT and DATEDIFF under routing (#2611):
// dates are the DATE, DATETIME and TIMESTAMP columns, notDates the rest, and
// the answer is why a call's date must not be read by the copy, or "".
//
// DateSubVeto is about DATE_SUB and SUBDATE under routing (#2611): dates are
// the DATE columns, times the DATETIME and TIMESTAMP columns without
// fractional seconds (a TIMESTAMP left out under a zone with clock changes),
// other the rest, and the answer is why a call must not be answered by the
// copy, or "".
//
// TimestampDiffVeto is about TIMESTAMPDIFF under routing (#2611): dates are
// the DATE columns and the DATETIME and TIMESTAMP columns without fractional
// seconds (a TIMESTAMP left out under a zone with clock changes), other the
// rest, and the answer is why a call must not be answered by the copy, or "".
//
// FloatVeto is about FLOAT columns under routing (#2827): floats are the
// FLOAT columns, star says the statement holds a star (Refs), and the answer
// is why the copy must not answer a statement that reads one, or "".
//
// AvgVeto is about AVG under routing (#2920): whole are the whole-number
// columns (TINYINT to BIGINT and BOOL, signed or not) and the DECIMALs, other
// the rest, and the answer is why an AVG must not be answered by the copy, or "".
// AvgDateVeto is about an AVG of arithmetic on dates (#3388), whatever the
// plan: dates are the DATE, DATETIME and TIMESTAMP columns.
//
// UnsignedVeto is about arithmetic on UNSIGNED whole numbers under routing
// (#2848): unsigned are the UNSIGNED TINYINT to BIGINT columns, star says the
// statement holds a star (Refs), and the answer is why the copy must not
// answer a statement that does arithmetic on one, or "".
//
// LengthVeto is about LENGTH, OCTET_LENGTH, BIT_LENGTH, CHAR_LENGTH and
// CHARACTER_LENGTH under routing (#2918): safe are the text columns in
// utf8mb4, utf8mb3 or ascii, other the rest, and the answer is why a call
// must not be answered by the copy, or "".
type ColumnTypes interface {
	ColumnVeto(dates, whole []string, star bool) string
	NameVeto(names []string) string
	DistinctVeto(safe, other []string) string
	UnixTimeVeto(dates, notDates, whole, notWhole []string) string
	CallsNow() bool
	DateComparedColumns() []string
	RoundVeto(safe, other []string) string
	DateFunctionVeto(dates, notDates []string) string
	DateSubVeto(dates, times, other []string) string
	TimestampDiffVeto(dates, other []string) string
	FloatVeto(floats []string, star bool) string
	UnsignedVeto(unsigned []string, star bool) string
	AvgVeto(whole, other []string) string
	AvgDateVeto(dates []string) string
	LengthVeto(safe, other []string) string
}

// Column is one result column with DuckDB's type name (INTEGER, VARCHAR,
// DECIMAL(10,2), TIMESTAMP, ...).
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// DateScale is how MySQL declares one column of an answer, when that column
// is a date and time (#2849). Known says the parent could tell; then Digits
// is its fractional seconds (0 to 6) and Timestamp says MySQL types it
// TIMESTAMP rather than DATETIME. Name, when set, is the name the column
// must have for the scale to be its own: a star's columns are lined up with
// the table's declared order, and a copy whose view returns them in another
// order would get another column's scale.
type DateScale struct {
	Known     bool
	Digits    int
	Timestamp bool
	Name      string
}

// Result is what came back. Cells are JSON-shaped values a browser can show
// as they are: nil, bool, string, json.Number (every digit kept), []any for
// a LIST and map[string]any for a STRUCT or JSON. Dates are "2006-01-02",
// timestamps RFC 3339 in UTC, HUGEINT and DECIMAL are text (a DECIMAL with
// exactly its scale: "10.00" for a DECIMAL(10,2)), a BLOB is its
// text when valid UTF-8 and "0x.." otherwise (always base64 under
// Session.MySQLText), NaN and infinities are text.
// A text cell longer than MaxCellBytes is cut and ends with a marker;
// TruncatedCells counts them.
type Result struct {
	Columns        []Column `json:"columns"`
	Rows           [][]any  `json:"rows"`
	Truncated      bool     `json:"truncated"`
	TruncatedCells int      `json:"truncated_cells"`
	// TruncatedBinary is how many of the TruncatedCells are binary cells
	// sent as base64 (Session.MySQLText): each is its first MaxCellBytes
	// bytes with no marker, which reads as a whole value, so the caller
	// must not return the answer as it is.
	TruncatedBinary int `json:"truncated_binary,omitempty"`
	// CutByCells: Truncated at Session.MaxCells, not at MaxRows.
	CutByCells bool          `json:"cut_by_cells,omitempty"`
	Elapsed    time.Duration `json:"elapsed_ns"`
	// Phases is where the time went, for the measurement #2026 asks for.
	Phases Phases `json:"phases"`
	// JoinOrderWritten: the join check (Session.JoinNDV) ran the statement
	// in the order written. JoinCheckSkipped: why the check could not be
	// made, when it was asked for and could not; the statement ran as it
	// would without it.
	JoinOrderWritten bool   `json:"-"`
	JoinCheckSkipped string `json:"-"`
	// JoinOrderConnected: the join check ran the statement in a connected
	// order of its tables (Session.TryConnectedJoinOrder), this one, by the
	// names that qualify them; "" otherwise. JoinOrderWritten is false then.
	JoinOrderConnected string `json:"-"`
	// WrittenOrderRetry is WrittenOrderRetryOK when the statement ran out of
	// memory in the copy's join order and this is its answer in the order
	// written (Session.RetryOutOfMemoryInWrittenOrder), "" otherwise.
	WrittenOrderRetry string `json:"-"`
	// JoinOrderByShape is the order Session.JoinOrderByShape ran the
	// statement in: JoinOrderByShapeWritten or JoinOrderByShapeConnected;
	// JoinOrderByShapeFailed when picking it failed on an error and the
	// statement ran in the copy's own order; "" when the shape does not
	// apply or the option was off.
	JoinOrderByShape string `json:"-"`
	// ImpliedInFilters is how many filters Session.ImpliedInFilters added
	// to the text that ran.
	ImpliedInFilters int `json:"-"`
	// SemijoinFilters is how many filters a join with a filtered small
	// table implies were added to the text that ran (semijoin.go).
	SemijoinFilters int `json:"-"`
	// Note is a sentence the caller adds for the reader, set by the parent
	// and never by the worker (#2210: the answer came from an earlier copy).
	Note string `json:"-"`
	// PrintNote is another such sentence: a column the MySQL port without
	// routing prints without the decimals or zero padding MySQL gives it
	// (#2829). Set by the parent, never by the worker.
	PrintNote string `json:"-"`
	// Waived is the first refusal the copy was let past for an expensive
	// routed statement (Session.HeavyOnCopy), "" when none: its answer may
	// differ from MySQL's.
	Waived string `json:"-"`
	// DateScales say how MySQL declares each column of the answer that is a
	// date and time (#2849), one per column, read by the parent from the
	// statement's select list and the tables' CREATE TABLE; nil when the
	// list could not be read that way. Set by the parent, never by the
	// worker.
	DateScales []DateScale `json:"-"`
	// Spool holds the rows instead of Rows (which is then nil) when the
	// result passed MaxResultBytes and Limits.SpoolMaxBytes let it go to a
	// file. The caller reads it and must Close it, which removes the file.
	Spool *Spool `json:"-"`
	// spooled and spoolRows are what the worker said: its rows went to the
	// file, this many, for spawn to open it with.
	spooled   bool
	spoolRows int64
}

// Phases times one run, worker side (reported by the child) and parent
// side. Every field is a duration; a zero one did not happen or was not
// measured. They nest: Total (the parent's whole run) contains Spawn (what
// the worker cost this statement, from starting it to its exit), which
// contains every child phase; Spawn minus the child phases is process start,
// result encoding and exit.
type Phases struct {
	// Child: opening the in-memory DuckDB and taking the connection.
	Open time.Duration `json:"open_ns"`
	// Child: checking the statement's shape, the caps and the restrictions
	// (everything before the views script).
	Lockdown time.Duration `json:"lockdown_ns"`
	// Child: installing the views script (CREATE VIEW over the copy), the
	// USE and the final configuration lock.
	Views time.Duration `json:"views_ns"`
	// Child: running the statement and collecting rows (= Elapsed). The
	// child cannot time its own encoding from inside the encoded message;
	// Spawn minus the child phases is that cost plus process start and exit.
	Query time.Duration `json:"query_ns"`
	// Parent: the worker for this statement, from starting it to its exit,
	// pipe included: NOT process start alone, which is Spawn minus the child
	// phases. For a worker that stays for another statement (#2084) it ends
	// when the whole result has arrived, since that worker does not exit.
	Spawn time.Duration `json:"spawn_ns"`
	// Parent: decoding the child's result.
	Decode time.Duration `json:"decode_ns"`
	// Parent: the whole run, from Slot.Run's entry.
	Total time.Duration `json:"total_ns"`
	// Standby: the statement ran on a worker started before it arrived
	// (#2236), or on one that had answered another (#2084). Open is then
	// zero, not counted against the statement: it was paid ahead of it, or,
	// for a statement that follows another at once, it overlaps the wait for
	// the job and is part of Spawn. Spawn runs from the hand-over of the job.
	Standby bool `json:"standby,omitempty"`
}

// ErrCopyNotLocal: the job names no local copy directory. v1 reads a local
// copy only; a copy that lives only on S3 is not queryable here.
var ErrCopyNotLocal = errors.New("running SQL on the copy needs a local copy directory; this copy lives only on S3")

// ErrBusy: the user already has a query running, or the runner is at its
// limit of concurrent workers.
var ErrBusy = errors.New("SQL on the copy is busy: every slot is taken and the line for one is full; try again in a moment")

// ErrResultTooLarge: the result would exceed Limits.MaxResultBytes. Either
// side may say so: the worker counts as it collects rows, and the parent
// counts what it reads from the pipe.
var ErrResultTooLarge = errors.New("the result is too large to return; narrow the query")

// UnavailableError: the copy cannot be queried here at all, whatever the
// statement (it lives only on S3, defines no view, holds the console's own
// configuration). Reason is written for the reader of whichever wire asked.
type UnavailableError struct{ Reason string }

func (e *UnavailableError) Error() string { return e.Reason }

// RefusedError: the statement was not run at all because of its shape (empty,
// more than one statement, not a SELECT, a syntax error).
type RefusedError struct{ Reason string }

func (e *RefusedError) Error() string { return "query refused: " + e.Reason }

// syntaxErrorPrefix starts the Reason of a statement the copy's parser does
// not read.
const syntaxErrorPrefix = "syntax error: "

// IsSyntaxError reports whether err says the copy's parser did not read the
// statement: refused before anything of it ran.
func IsSyntaxError(err error) bool {
	var refused *RefusedError
	return errors.As(err, &refused) && strings.HasPrefix(refused.Reason, syntaxErrorPrefix)
}

// ColumnsDifferError: the statement was not run because the caller asked for
// MySQL's answer (Session.StrictStar) and the copy's would hold other columns
// or other rows: a star, or a NATURAL JOIN, over a table whose columns on the
// copy are not MySQL's (#2111), or the name of a column the copy does not
// hold (#2123). A decision about the statement, not a fault
// of the copy: read routing sends the statement to MySQL and counts it apart.
type ColumnsDifferError struct{ Reason string }

func (e *ColumnsDifferError) Error() string { return e.Reason }

// MayHaveChangedError: the statement was not run because the caller asked
// for an answer only over tables with no change since their snapshot
// (Session.UnchangedWithin), and that does not hold or could not be
// established (#2085). Reason says which: a table that changed, or what kept
// the question from being answered. Like ColumnsDifferError, a decision
// about the statement and not a fault of the copy: read routing sends the
// statement to MySQL under the freshness rule it had before asking.
type MayHaveChangedError struct{ Reason string }

func (e *MayHaveChangedError) Error() string { return e.Reason }

// ErrStartedOnly: the statement was not run because the caller asked only
// for what it reads to be made ready, and it was (#3923): the PostgreSQL
// port's first statement for a server whose recent changes are not kept yet.
// Not a refusal and not a fault of the copy: the caller runs it after.
var ErrStartedOnly = errors.New("the statement's tables were made ready and the statement was not run")

// JoinCounts is what the join check reads (Session.JoinNDV): NDV, the
// source's count of distinct values of each column by lowercased name. Not
// changed once given to a Session.
type JoinCounts struct {
	NDV map[string]float64
}

// joinNDV is s's counts for the worker, nil for no check.
func (s Session) joinNDV() map[string]float64 {
	if s.JoinNDV == nil {
		return nil
	}
	return s.JoinNDV.NDV
}

// JoinTooBigError: the statement was not run because the caller asked for
// the join check (Session.JoinNDV) and the copy's plan of it has a join
// estimated far past its inputs both in the copy's join order and in the
// order written (joinguard.go). Reason names the joins. A decision about the
// statement made before it ran, not a fault of the copy: the PostgreSQL port
// sends it to the source.
type JoinTooBigError struct{ Reason string }

func (e *JoinTooBigError) Error() string { return e.Reason }

// BehindSourceError: the statement was not run because its server has a
// limit on how far behind the source the copy may answer (#2777), and the
// data the statement would read is further behind than that, or how far
// behind it is cannot be told (Unknown). A decision about the copy's
// freshness, not a fault of the copy: read routing sends the statement to
// MySQL; a connection that does not route gets Reason as its error. Reason
// is written for a MySQL client.
type BehindSourceError struct {
	Reason  string
	Unknown bool
}

func (e *BehindSourceError) Error() string { return e.Reason }

// QueryError: DuckDB ran (or tried to run) the statement inside the sandbox
// and failed. Message is DuckDB's own text: a Permission Error for a path
// outside the copy, an Out of Memory Error past the cap, a Binder Error for
// an unknown column.
type QueryError struct {
	Message string
	// WrittenOrderRetry is what the retry in the order written
	// (Session.RetryOutOfMemoryInWrittenOrder) did with an out-of-memory
	// error: WrittenOrderRetryFailed when the second run ran out of memory
	// or time too (Message is the first run's, with a sentence that says
	// so), or one of the WrittenOrderRetrySkipped* names when it was not run
	// again. "" otherwise.
	WrittenOrderRetry string
	// ranWrittenOrder: the join check ran the statement in the order
	// written, as the worker's answer said, or its stderr when the kernel
	// stopped it. For writtenOrderRetryWanted.
	ranWrittenOrder bool
	// NoDatabase: the statement ran with no database and named a table
	// without one, which the copy looked up in main and did not find
	// (#3514). MySQL answers that with "No database selected" (1046); the
	// MySQL port does too. Message is still the copy's own text.
	NoDatabase bool
	// Check: the error is from the checks that end the views script
	// (DeclineSQL), which ran before the statement (#3643). Message is
	// DuckDB's text as for any other error.
	Check bool
}

func (e *QueryError) Error() string { return e.Message }

// logConnectedOrderNote says why the join check did not use a connected
// order for out, a statement it refused, when it tried one: at debug level
// when the statement has another shape or no connected order, as a warning
// when a step did not work.
func logConnectedOrderNote(out wireResult) {
	switch {
	case out.ConnectedOrderNote == "":
	case out.ConnectedOrderFailed:
		slog.Warn("sql on the copy: a connected order of a statement's tables could not be tried; the statement is refused for its joins", "why", out.ConnectedOrderNote)
	default:
		slog.Debug("sql on the copy: no connected order of a statement's tables is used; the statement is refused for its joins", "why", out.ConnectedOrderNote)
	}
}

// ranWrittenOrder reports whether joinOrder, a worker's wireResult.JoinOrder,
// is one of the order written: as written, or in a connected order of the
// statement's tables, which runs in the order written too.
func ranWrittenOrder(joinOrder string) bool {
	return joinOrder == joinOrderWritten || joinOrder == joinOrderConnected
}

// engineError is the QueryError of a worker's answer whose error is the
// engine's (errQuery): its text, and the join order it ran in, which the
// retry in the order written reads (oomretry.go).
func engineError(out wireResult, spill spillSpec, noSpill error) *QueryError {
	return &QueryError{Message: spillCapMessage(out.Error.Message, spill, noSpill), ranWrittenOrder: ranWrittenOrder(out.JoinOrder), NoDatabase: out.NoDatabase, Check: out.CheckFailed}
}

// TimeoutError: the worker ran past Limits.Timeout and was killed.
type TimeoutError struct {
	Limit time.Duration
	PID   int
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("the query ran longer than %s and was stopped", e.Limit)
}

// WorkerError: the child could not start, died without a result, or could
// not prepare its session. Stderr carries the child's last output.
type WorkerError struct {
	Err    error
	PID    int
	Stderr string
}

func (e *WorkerError) Error() string {
	msg := "sql worker: " + e.Err.Error()
	if s := strings.TrimSpace(e.Stderr); s != "" {
		msg += "\n" + s
	}
	return msg
}

func (e *WorkerError) Unwrap() error { return e.Err }

// Config builds a Runner.
type Config struct {
	// Exe is the worker executable; empty means the current binary, which
	// is what the console uses (on Linux /proc/self/exe, so a package
	// upgrade mid-run keeps re-executing the binary this process runs, not
	// a newer one with a different protocol; elsewhere os.Executable).
	Exe string
	// Args are the worker's arguments; nil means []string{WorkerCommand}, the
	// console's hidden subcommand. A non-nil empty slice means no arguments
	// (the package's tests re-execute the test binary).
	Args []string
	// Limits are the defaults every Job runs under unless it overrides them;
	// zero fields fall back to DefaultLimits.
	Limits Limits
	// MaxInFlight caps how many workers run at once across all users; 0
	// means DefaultMaxInFlight.
	MaxInFlight int
	// Extra is how many statements more than MaxInFlight may run at once
	// while ExtraFits says there is room for them (#3717, extraslots.go). 0,
	// or no ExtraFits: none.
	Extra int
	// ExtraFits reports whether one statement more fits beside the running
	// ones; an error (the memory could not be read) is no room, and counted
	// apart. It is called with no lock held, from one goroutine at a time.
	ExtraFits func(running int) (bool, error)
	// MaxWait is how long Reserve waits for a slot before refusing (#2033);
	// 0 means DefaultMaxWait, a negative value refuses at once, NoMaxWait
	// waits until a slot is free or the caller leaves.
	MaxWait time.Duration
	// MaxWaiters bounds how many callers wait at once; past it Reserve
	// refuses at once. 0 means DefaultMaxWaiters.
	MaxWaiters int
	// SpillDir is where workers spill past their memory limit (#2210): the
	// parent makes one private directory per statement under it and removes
	// it when the worker exits. Empty means os.TempDir(), where bintrail's
	// other DuckDB sessions spill too. It must not lie inside a copy
	// directory: those are readable by the statement.
	SpillDir string
	// Standby keeps workers started ahead of the statements that will use
	// them (#2236): once a statement has run, one per slot waits with its
	// DuckDB open, so the next statement does not pay the process start and
	// the open. Each still serves ONE statement and exits, unless
	// WorkerStatements says otherwise. Off unless set: a Runner that keeps
	// processes must be closed (Close).
	Standby bool
	// WorkerStatements is how many statements one worker answers, one after
	// another, before it is replaced (#2084). It needs Standby. 0 or 1: one
	// statement per process. Above that a worker that answered goes back to
	// wait for the next statement, with a new DuckDB opened for it, and there
	// are never more workers than MaxInFlight plus Extra, waiting and running
	// together.
	// A worker is also replaced when what it holds between statements passes
	// an eighth of the statement's memory limit (retireResident), and always
	// when its statement was stopped: at the timeout, by the caller, past the
	// result cap or by the kernel.
	WorkerStatements int
	// StandbyIdle is how long the standbys are kept with no statement
	// running or arriving; after it they are stopped, and the next statement
	// starts its own worker. 0 means DefaultStandbyIdle.
	StandbyIdle time.Duration
	// WorkerNice is how many nice values below this process each worker
	// runs, 0 to 19 (#3321): 0 keeps them at its priority. Linux only; a
	// worker that cannot be lowered starts at this process's priority, and
	// the log says why once per change. Callers take it from
	// WorkerNiceFrom(os.Getenv(WorkerNiceEnv)).
	WorkerNice int
	// SpillRoom is added to each worker's memory cgroup (#3446), past what
	// CeilingBytes says: room for what it spilled and the disk has not taken
	// yet. The kernel charges those pages to the cgroup like the worker's own
	// memory, cannot take them back until they are written, and stops the
	// worker when the two meet the ceiling: in the runs looked at, with 1.8
	// to 2.3 GB of its own under 2.5 GB, 280 to 710 MB of them. A ceiling
	// reserves nothing. 0 (every caller but the PostgreSQL router): the
	// ceiling is CeilingBytes. Negative is 0.
	SpillRoom int64
}

// DefaultStandbyIdle is how long standby workers outlive the last statement:
// long enough for a person or a dashboard working with the copy to find one
// ready every time, short enough that an install nobody runs SQL on keeps no
// idle process.
const DefaultStandbyIdle = 5 * time.Minute

// DefaultWorkerStatements is a count of statements for Config.WorkerStatements
// that bounds what a process can accumulate over its life without paying a
// process start more than once in a few hundred statements.
const DefaultWorkerStatements = 500

// retireResidentFloor is the least a worker may hold between statements
// before it is replaced, whatever the memory limit: a process with the engine
// loaded and nothing open holds tens of megabytes of its own.
const retireResidentFloor = 128 << 20

// retireResident is how much a worker may hold between statements, its DuckDB
// closed, and still be given the next: an eighth of the memory limit, at
// least retireResidentFloor. What it holds then counts against the next
// statement's memory cgroup (#2226), whose headroom over the limit is a
// quarter of it, so a worker is replaced before it has used half of that.
func retireResident(memoryLimit string) int64 {
	mem, err := cliutil.ParseByteSize(memoryLimit)
	if err != nil {
		return retireResidentFloor
	}
	return max(mem/8, retireResidentFloor)
}

// retire reports whether a worker that has answered served statements, of
// the most it may, and holds resident bytes (0: not known) is replaced
// instead of being given another.
func retire(served, most int, resident int64, memoryLimit string) bool {
	return served >= most || resident > retireResident(memoryLimit)
}

// Standbys that die before they are used are a sign that keeping them costs
// more than it gives (a host short of memory picks them first: they ask for
// it). After standbyMaxDeaths in a row none is started for standbyOffFor.
const (
	standbyMaxDeaths = 3
	standbyOffFor    = 5 * time.Minute
)

// SpillFactor is how much disk a worker may spill to, as a multiple of its
// memory limit (#2210): 8 GiB at the default 2 GiB, so two workers at once
// hold at most 16 GiB, and only while they run. Measured on DuckDB 1.4.5 over
// sysbench-tpcc snapshots (20 M and 60 M row tables with 4 M and 8.5 M changes
// waiting): statements that ran out of a 512 MiB limit without a temp
// directory finished with one, writing at most 1.6 times the limit; a DISTINCT
// over 20 M integers at 128 MB needed more than twice it.
const SpillFactor = 4

// spillCapMessage is the message a user reads for a statement that ran out
// of room. DuckDB's own text for a full spill directory goes on to advise
// "PRAGMA max_temp_directory_size", which the locked session refuses, and the
// figures it quotes are the DISK cap; a MySQL client shows 512 bytes of it.
// So its first sentence is kept and the rest replaced. A statement that had
// no disk at all (noSpill) and ran out of memory says why it had none.
func spillCapMessage(msg string, spill spillSpec, noSpill error) string {
	first := func(s string) string {
		if i := strings.Index(s, ")."); i >= 0 {
			return s[:i+2]
		}
		if i := strings.IndexByte(s, '\n'); i >= 0 {
			return s[:i]
		}
		return s
	}
	switch {
	case spill.Dir != "" && strings.Contains(msg, "failed to offload data block"):
		return first(msg) + fmt.Sprintf(" The statement needed more than its memory and also filled the %d MB of disk it may use past it.", spill.MaxBytes>>20)
	case spill.Dir != "" && strings.Contains(msg, "No space left on device"):
		return "Out of Memory Error: the disk this statement spills to past its memory is full."
	case spill.Dir == "" && noSpill != nil && strings.Contains(msg, "Out of Memory Error"):
		return first(msg) + " It could not use the disk past its memory: " + noSpill.Error() + "."
	}
	return msg
}

// spillPrefix names a statement's spill directory under Config.SpillDir.
// minSpillBytes is the least a statement is given to spill to; with less
// room than that it runs without the disk, as before #2210.
const (
	spillPrefix = "bintrail-sql-spill-"
	// spoolPrefix names a statement's result-file directory (Limits.SpoolMaxBytes).
	spoolPrefix   = "bintrail-sql-result-"
	minSpillBytes = 256 << 20
)

// resultEnvelopeBytes is what a worker's answer may carry beside its rows
// (the request for its views, the columns, the phases, an error): the
// worker holds the rows themselves to MaxResultBytes, and the parent's cap
// on the whole answer, the backstop against a worker gone wrong, must not
// refuse a result whose rows were within it.
const resultEnvelopeBytes = 1 << 20

// staleSpillAge is how old a spill directory must be before a sweep removes
// it as left behind: one a worker kept writing after its parent died (the
// worker has its own process group, so it outlives the parent until its own
// deadline, Timeout plus selfDeadlineGrace) and that nothing removed. Ten
// minutes, or four times the timeout when that is longer, so a live
// statement of another console on the same host is never taken. A sweep runs
// when the Runner is built and again at most every spillSweepEvery, so a
// directory a crash left goes within minutes of the restart, not at the next
// one.
const (
	minStaleSpillAge = 10 * time.Minute
	spillSweepEvery  = 10 * time.Minute
)

func (r *Runner) staleSpillAge() time.Duration {
	return max(minStaleSpillAge, 4*r.limits.Timeout)
}

// DefaultMaxWait and DefaultMaxWaiters bound the line for a slot (#2033):
// a burst of statements (a dashboard drawing its panels, two people at
// once) waits up to half a minute instead of failing, and only a bounded
// number of callers wait, so a flood is still refused rather than parked.
const (
	DefaultMaxWait    = 30 * time.Second
	DefaultMaxWaiters = 16
)

// NoMaxWait is the MaxWait of a line with no time bound: a caller waits its
// turn for as long as it stays, the way a statement waits for a thread on a
// MySQL server, and is never told "busy" for having waited. What ends the
// wait is a slot, or the caller's context (the client left). MaxWaiters
// still bounds how many wait.
const NoMaxWait = time.Duration(math.MaxInt64)

// Runner spawns workers and keeps the per-user and the global gate.
type Runner struct {
	exe         string
	args        []string
	limits      Limits
	maxInFlight int
	maxWait     time.Duration
	maxWaiters  int
	spillRoot   string
	extra       extraSlots

	// spillMu guards the spill bookkeeping: when the last sweep ran, and the
	// last reason a statement could not spill ("" when it could), so the log
	// says so once per change instead of once per statement.
	spillMu        sync.Mutex
	spillSweptAt   time.Time
	spillLastError string
	// spoolReserved is the disk the result files alive now may take
	// (reserveSpool), and spoolLastError, both under spillMu, the last
	// reason a statement could not have one, said once per change.
	spoolReserved  int64
	spoolLastError string

	// fence is where a worker gets a memory cgroup of its own (#2226), found
	// once; fenceLastError, under spillMu, is the last reason a statement
	// ran without one, logged once per change like the spill's. It is kept
	// without file paths (plainReason): the settings panel shows it, and a
	// statement's cgroup has a new name every time, which is not a change.
	fence          fence
	fenceLastError string
	// workerNice is Config.WorkerNice; niceLastError, under spillMu, the
	// last reason a worker could not be lowered ("" when it could), logged
	// once per change like the fence's.
	workerNice    int
	niceLastError string
	// niceSaid, under spillMu: the first lowered worker has been logged.
	niceSaid bool

	mu       sync.Mutex
	busy     map[string]bool
	inFlight int
	// waiters are the callers parked in Reserve, in the order they arrived.
	// A release hands the freed slot to the first of them that can use it.
	waiters []*waiter

	// The standby workers (#2236), guarded by mu: at most one per slot.
	standby     bool
	standbyIdle time.Duration
	standbys    []*worker
	// workerStatements above 1: a worker answers that many statements
	// (#2084). lent, under mu, counts the workers that are out with a
	// statement and come back, so that waiting and running together they
	// never pass mostLocked.
	workerStatements int
	lent             int
	standbyTimer     *time.Timer
	// standbyDeaths counts standbys found dead in a row; standbyOffUntil is
	// until when none is started after too many; standbyNote is the last
	// thing logged about them, so the log says it once per change.
	standbyDeaths   int
	standbyOffUntil time.Time
	standbyNote     string
	// standbyLastDeath is how the last standby found dead ended, for the
	// log line that says they are paused.
	standbyLastDeath string
	closed           bool
	// topUps counts top-ups in flight, so Close can wait for them.
	topUps sync.WaitGroup
	// standbyUsed counts statements that ran on a standby; started counts
	// worker processes started, for any reason.
	standbyUsed atomic.Int64
	started     atomic.Int64

	// onStart is a test hook that receives the child's pid.
	onStart func(pid int)
	// beforeHandOver is a test hook that receives a standby just taken for
	// a statement, before its job is written.
	beforeHandOver func(w *worker)
	// beforeKeep is a test hook that receives a worker that stays once it
	// has answered, before it is decided whether it is kept.
	beforeKeep func(w *worker)
	// afterSpoolDir is a test hook that receives a statement's result-file
	// folder once it is made, before the job is written.
	afterSpoolDir func(dir string)
	// beforeWrittenOrderRetry is a test hook called once a first attempt of
	// a statement that asked for the retry in the order written failed,
	// before the retry is decided (oomretry.go).
	beforeWrittenOrderRetry func()
}

// New builds a Runner.
func New(cfg Config) *Runner {
	sayMemLog()
	r := &Runner{
		exe:         cfg.Exe,
		args:        cfg.Args,
		limits:      cfg.Limits.withDefaults(DefaultLimits()),
		maxInFlight: cfg.MaxInFlight,
		maxWait:     cfg.MaxWait,
		maxWaiters:  cfg.MaxWaiters,
		spillRoot:   cfg.SpillDir,
		standby:     cfg.Standby,
		standbyIdle: cfg.StandbyIdle,
		workerNice:  min(max(cfg.WorkerNice, 0), maxNice),
		busy:        map[string]bool{},
	}
	if r.maxInFlight <= 0 {
		r.maxInFlight = DefaultMaxInFlight
	}
	if r.maxWait == 0 {
		r.maxWait = DefaultMaxWait
	}
	if r.maxWaiters <= 0 {
		r.maxWaiters = DefaultMaxWaiters
	}
	if r.spillRoot == "" {
		r.spillRoot = os.TempDir()
	}
	if r.standbyIdle <= 0 {
		r.standbyIdle = DefaultStandbyIdle
	}
	if cfg.Extra > 0 && cfg.ExtraFits != nil {
		r.extra = extraSlots{most: cfg.Extra, fits: cfg.ExtraFits, look: make(chan struct{}, 1), every: extraRecheck}
	}
	if cfg.Standby && cfg.WorkerStatements > 1 {
		r.workerStatements = cfg.WorkerStatements
	}
	r.sweepSpillDue(time.Now(), true)
	if _, err := r.SpillState(r.limits.MemoryLimit); err != nil {
		r.noteSpill(err)
	}
	r.fence = fenceFor()
	r.fence.spillRoom = max(cfg.SpillRoom, 0)
	if r.fence.root != "" {
		sweepFences(r.fence.root)
		slog.Info("sql on the copy: each statement runs in a memory cgroup of its own", "under", r.fence.root)
	} else if r.fence.why != "" {
		// Info, not a warning: this is how a statement ran before #2226, and
		// a warning is kept for a fence that was there and stopped working.
		slog.Info("sql on the copy: statements run without a memory cgroup of their own, so one that outgrows its memory is stopped only when the host runs out", "reason", r.fence.why)
	}
	return r
}

// fenceFor finds the Runner's fence; a variable so a test can give one.
var fenceFor = func() fence {
	if !fenceReason {
		return fence{}
	}
	self, err := procSelfCgroup()
	if err != nil {
		return fence{why: "DBTrail's own cgroup cannot be read: " + plainReason(err)}
	}
	return findFence(cgroupMount, self, cgroupDelegated, settleInLeaf)
}

// WorkerStatements is how many statements one worker answers before it is
// replaced: 1 for a Runner whose workers serve one each.
func (r *Runner) WorkerStatements() int { return max(r.workerStatements, 1) }

// WorkersStarted is how many worker processes this Runner has started. With
// workers that stay it grows far slower than the statements they answer.
func (r *Runner) WorkersStarted() int64 { return r.started.Load() }

// Running and Waiting are how many statements run now and how many wait
// for a slot now.
func (r *Runner) Running() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inFlight
}

func (r *Runner) Waiting() int { return r.waitingNow() }

// MaxInFlight is how many statements run at once with no room to be found
// for them: the extra ones (Config.Extra, ExtraState) are not counted, so
// that MaxInFlight running with others waiting still reads as a full pool.
func (r *Runner) MaxInFlight() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxInFlight
}

// SetMaxInFlight changes how many statements run at once, Config.Extra not
// counted, which stays as it is, while the Runner
// serves (#2546): a router makes room for the copy's tails when a server
// turns to fresh mode, and gives it back when the last one turns fast.
// Nothing that runs is stopped. Lowered below what runs now, no statement is
// let in until enough have ended; the standbys past the new count are
// stopped, and a kept worker that comes back past it is not kept (keep).
// Raised, the statements waiting are let in at once, and the standbys are
// topped up only when some are kept now: an install nobody runs SQL on, or
// one whose standbys were stopped for idleness, starts none.
//
// A statement's share of the spill disk (SpillState) is worked out from the
// count when it starts. Right after a raise, the statements that started
// under the lower count keep their larger shares while the new ones get the
// smaller ones, so for as long as both run the shares together can pass
// half of the free disk, never all of it. No share rule avoids that without
// refusing the new statements any disk; it ends with the statements that
// started before the raise. A statement in an extra slot (Config.Extra) is the
// same: it takes a share worked out with itself counted, those before it keep
// theirs, so that MaxInFlight statements have the disk they have without
// extra slots.
func (r *Runner) SetMaxInFlight(n int) error {
	if n < 1 {
		return fmt.Errorf("%d statements at once: at least 1 must run", n)
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("the SQL runner is closed")
	}
	r.maxInFlight = n
	var stop []*worker
	if keep := max(r.mostLocked()-r.lent, 0); len(r.standbys) > keep {
		// The newest go: the oldest has had the longest to finish opening.
		stop = append(stop, r.standbys[keep:]...)
		clear(r.standbys[keep:])
		r.standbys = r.standbys[:keep]
	}
	topUp := len(r.standbys) > 0
	r.grantLocked()
	r.lookLocked()
	r.mu.Unlock()
	for _, w := range stop {
		go stopStandby(w)
	}
	if topUp {
		r.topUpStandbys()
	}
	return nil
}

// slotsInUse is how many statements run at once as things are: MaxInFlight
// without the extra slots, or what runs now when that is more.
func (r *Runner) slotsInUse() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return max(r.maxInFlight, r.inFlight)
}

// SpillRoom is Config.SpillRoom.
func (r *Runner) SpillRoom() int64 { return r.fence.spillRoom }

// FenceState reports whether a statement runs in a memory cgroup of its own
// (#2226) and, when it does not on a host where it could, why. Without one a
// statement that outgrows its memory can only be stopped by the kernel once
// the whole host is out of memory, where the choice is not confined to the
// statement. The reason is empty off Linux, where there is nothing to set up.
func (r *Runner) FenceState() (fenced bool, reason string) {
	if r.fence.root == "" {
		return false, r.fence.why
	}
	r.spillMu.Lock()
	defer r.spillMu.Unlock()
	return r.fenceLastError == "", r.fenceLastError
}

// noteFence logs a change in whether statements get their cgroup, as
// noteSpill does for the disk: once when they stop, once when they do again.
func (r *Runner) noteFence(err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	plain := ""
	if err != nil {
		plain = plainReason(err)
	}
	r.spillMu.Lock()
	changed := plain != r.fenceLastError
	r.fenceLastError = plain
	r.spillMu.Unlock()
	switch {
	case !changed || !fenceReason:
	case err != nil:
		slog.Warn("sql on the copy: statements run without a memory cgroup of their own, so one that outgrows its memory is stopped only when the host runs out", "reason", msg)
	default:
		slog.Info("sql on the copy: each statement runs in a memory cgroup of its own again")
	}
}

// sweepSpillDue sweeps when the last sweep is older than spillSweepEvery, or
// when forced.
func (r *Runner) sweepSpillDue(now time.Time, force bool) {
	r.spillMu.Lock()
	due := force || now.Sub(r.spillSweptAt) >= spillSweepEvery
	if due {
		r.spillSweptAt = now
	}
	r.spillMu.Unlock()
	if due {
		sweepSpill(r.spillRoot, now.Add(-r.staleSpillAge()))
	}
}

// sweepSpill removes the spill directories under root last written before
// cutoff: what a parent that died mid-statement left behind. Best-effort.
func sweepSpill(root string, cutoff time.Time) {
	entries, err := os.ReadDir(root)
	if err != nil {
		// SpillState reports a root that cannot be used; this is only the
		// cleanup, and it has nothing to remove from a root it cannot read.
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), spillPrefix) && !strings.HasPrefix(e.Name(), spoolPrefix) {
			continue
		}
		if info, err := e.Info(); err == nil && info.ModTime().Before(cutoff) {
			if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
				slog.Warn("sql on the copy: could not remove a spill directory left behind", "dir", filepath.Join(root, e.Name()), "error", err)
			}
		}
	}
}

// spillFSFor is spillFS, a variable so a test can give a full or an
// in-memory root.
var spillFSFor = spillFS

// SpillState is how much disk one statement with memoryLimit may spill to
// past it: SpillFactor times the memory, and no more than a share of the
// space free under the spill root (half of it, split between the statements
// that can run at once), because that disk may be the one capture writes to.
// The error says why a statement cannot spill at all: the memory does not
// parse, the root cannot be read, it is in memory (a tmpfs, where spilling
// would take memory memory_limit does not count), or it has too little room.
// The console's settings panel shows the same answer.
func (r *Runner) SpillState(memoryLimit string) (int64, error) {
	mem, err := cliutil.ParseByteSize(memoryLimit)
	if err != nil {
		return 0, fmt.Errorf("the memory limit %q does not parse: %w", memoryLimit, err)
	}
	if mem <= 0 {
		return 0, fmt.Errorf("the memory limit %q is not a size", memoryLimit)
	}
	free, inMemory, err := spillFSFor(r.spillRoot)
	if err != nil {
		return 0, fmt.Errorf("the temporary directory %s cannot be used: %w", r.spillRoot, err)
	}
	if inMemory {
		return 0, fmt.Errorf("the temporary directory %s is in memory (tmpfs), where spilling would use memory; point TMPDIR at a folder on disk", r.spillRoot)
	}
	limit := SpillFactor * mem
	slots := r.slotsInUse()
	if free >= 0 {
		limit = min(limit, free/int64(2*slots))
	}
	if limit < minSpillBytes {
		return 0, fmt.Errorf("the temporary directory %s has %d MB free, and a statement's share of it (half, split between the %d that can run at once) is too little to spill to", r.spillRoot, free>>20, slots)
	}
	return limit, nil
}

// reserveSpool reserves max bytes of the spill root's disk for a result
// file, and returns what gives them back. Result files follow the spill
// directories' rules: never on a disk in memory (tmpfs), where a file is
// memory outside every limit; and all of them alive at once take at most
// half the free disk, which capture may write to too. They outlive the
// statement (a client may read for long after the worker is gone), so they
// are counted here, not by the slots. A file that cannot be had only means
// a result past the memory cap is refused, as before.
func (r *Runner) reserveSpool(max int64) (release func(), err error) {
	free, inMemory, err := spillFSFor(r.spillRoot)
	if err != nil {
		return nil, fmt.Errorf("the temporary directory %s cannot be used: %w", r.spillRoot, err)
	}
	if inMemory {
		return nil, fmt.Errorf("the temporary directory %s is in memory (tmpfs), where a result file would use memory; point TMPDIR at a folder on disk", r.spillRoot)
	}
	r.spillMu.Lock()
	defer r.spillMu.Unlock()
	if free >= 0 && r.spoolReserved+max > free/2 {
		return nil, fmt.Errorf("the temporary directory %s has %d MB free, and half of it is already taken by the large results being read (%d MB)",
			r.spillRoot, free>>20, r.spoolReserved>>20)
	}
	r.spoolReserved += max
	var once sync.Once
	return func() {
		once.Do(func() {
			r.spillMu.Lock()
			r.spoolReserved -= max
			r.spillMu.Unlock()
		})
	}, nil
}

// SpoolRoom says whether a result file of up to max bytes could be had now
// (reserveSpool), without reserving it: for a caller that would rather not
// run a statement whose large result would be refused for want of one.
func (r *Runner) SpoolRoom(max int64) bool {
	free, inMemory, err := spillFSFor(r.spillRoot)
	if err != nil || inMemory {
		return false
	}
	r.spillMu.Lock()
	defer r.spillMu.Unlock()
	return free < 0 || r.spoolReserved+max <= free/2
}

// noteSpool logs a change in whether large results can go to a file, once
// per change, as noteSpill does for spilling.
func (r *Runner) noteSpool(err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	r.spillMu.Lock()
	changed := msg != r.spoolLastError
	r.spoolLastError = msg
	r.spillMu.Unlock()
	switch {
	case !changed:
	case err != nil:
		slog.Warn("sql on the copy: a large result cannot go to a file, so one past the memory cap is refused", "reason", msg)
	default:
		slog.Info("sql on the copy: large results can go to a file again", "root", r.spillRoot)
	}
}

// noteSpill logs a change in whether statements can spill: the first
// statement that cannot, with why, and the first that can again. Not every
// statement: a dashboard sends several at once.
func (r *Runner) noteSpill(err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	r.spillMu.Lock()
	changed := msg != r.spillLastError
	r.spillLastError = msg
	r.spillMu.Unlock()
	switch {
	case !changed:
	case err != nil:
		slog.Warn("sql on the copy: statements cannot use the disk past their memory, so a heavy one fails instead of slowing down", "reason", msg)
	default:
		slog.Info("sql on the copy: statements can use the disk past their memory again", "root", r.spillRoot)
	}
}

// makeSpill makes the private spill directory for one statement and returns
// its spec, or a zero spec with the reason when it cannot spill: the
// statement then runs as before #2210, failing past its memory instead of
// slowing down, and its error says why it had no disk (spillCapMessage).
func (r *Runner) makeSpill(memoryLimit string) (spillSpec, error) {
	r.sweepSpillDue(time.Now(), false)
	limit, err := r.SpillState(memoryLimit)
	if err == nil {
		var dir string
		if dir, err = os.MkdirTemp(r.spillRoot, spillPrefix); err == nil {
			r.noteSpill(nil)
			return spillSpec{Dir: dir, MaxBytes: limit}, nil
		}
		err = fmt.Errorf("could not make a folder under %s: %w", r.spillRoot, err)
	}
	r.noteSpill(err)
	return spillSpec{}, err
}

// IsWorkerInvocation reports whether args (os.Args) start a worker: the first
// argument is WorkerCommand. Embedders that do work in main() before calling
// consoleapp.Main should check this first (consoleapp.RunSQLWorkerIfInvoked
// does), so that work is not repeated for every query.
func IsWorkerInvocation(args []string) bool {
	return len(args) > 1 && args[1] == WorkerCommand
}

// Run runs one job to completion and returns its result, or one of the
// typed errors above (RefusedError, QueryError, TimeoutError, WorkerError,
// ErrCopyNotLocal, ErrBusy, ErrResultTooLarge) or ctx.Err() when the caller
// cancelled. Refusals that need no worker (empty SQL, no local copy, user
// busy) return before any process starts. Reserve + Slot.Run, for a caller
// that has nothing to prepare between the two.
func (r *Runner) Run(ctx context.Context, job Job) (Result, error) {
	if strings.TrimSpace(job.SQL) == "" {
		return Result{}, &RefusedError{Reason: "the query is empty"}
	}
	if !localCopy(job.CopyDirs) {
		return Result{}, ErrCopyNotLocal
	}
	slot, err := r.Reserve(ctx, job.User)
	if err != nil {
		return Result{}, err
	}
	return slot.Run(ctx, job)
}

// Slot is a reserved worker slot: the global one and, when a user was
// named, that user's. It serves ONE job (Run releases it) or is given back
// with Release. A Slot is what lets a caller take the slot BEFORE the work
// that prepares a job (#2026: the console builds the views, which reads the
// index and walks the copy, and a request that will be refused as busy must
// not pay for that), so the refusal costs nothing and the slot is not held
// idle by a caller that failed to prepare.
type Slot struct {
	r        *Runner
	user     string
	released bool
	running  bool
	mu       sync.Mutex
}

// Reserve takes a slot for user ("" = the global slot only). When none is
// free it waits, up to MaxWait, for one (#2033), then refuses with an error
// that is ErrBusy. A full line (MaxWaiters callers already waiting) refuses
// at once, and so does a negative MaxWait. A ctx that ends while waiting
// returns its error: the caller left, nobody is told "busy".
//
// First come, first served, among those a freed slot is of use to: a release
// hands the slot to the waiter that has waited longest and can take it. One
// whose own per-person slot is busy cannot, and is passed over, not waited
// behind, so it never parks the callers after it. The order matters once
// the line is long (the router lets it grow, #2327): were every waiter woken
// to race for the slot, some would lose every race and be refused at the
// end of their wait while later arrivals were served.
func (r *Runner) Reserve(ctx context.Context, user string) (*Slot, error) {
	r.mu.Lock()
	if r.acquireLocked(user) {
		r.mu.Unlock()
		return &Slot{r: r, user: user}, nil
	}
	if r.maxWait < 0 || len(r.waiters) >= r.maxWaiters {
		r.mu.Unlock()
		return nil, ErrBusy
	}
	w := &waiter{user: user, granted: make(chan struct{})}
	r.waiters = append(r.waiters, w)
	r.lookLocked()
	r.mu.Unlock()

	// The wait is not the statement running: its own time cap, if it has
	// one that can be held, does not count it.
	defer stmtclock.Hold(ctx)()
	// No timer on a line with no time bound: its channel stays nil and is
	// never ready.
	var timeUp <-chan time.Time
	if r.maxWait != NoMaxWait {
		timer := time.NewTimer(r.maxWait)
		defer timer.Stop()
		timeUp = timer.C
	}
	var gaveUp error
	select {
	case <-w.granted:
		if ctx.Err() != nil {
			// Handed a slot as it left: given back, for the next in line.
			r.release(user)
			return nil, ctx.Err()
		}
		return &Slot{r: r, user: user}, nil
	case <-ctx.Done():
		gaveUp = ctx.Err()
	case <-timeUp:
		gaveUp = &BusyError{Waited: r.maxWait, MaxInFlight: r.slotsInUse()}
	}
	r.mu.Lock()
	if w.got {
		// The slot was handed over in the same instant the wait ended. It
		// is this caller's now and nobody else was offered it: a caller
		// whose wait ran out uses it, one that left gives it back, which
		// offers it to the next in line.
		r.mu.Unlock()
		if ctx.Err() != nil {
			r.release(user)
			return nil, ctx.Err()
		}
		return &Slot{r: r, user: user}, nil
	}
	r.waiters = slices.DeleteFunc(r.waiters, func(o *waiter) bool { return o == w })
	r.mu.Unlock()
	return nil, gaveUp
}

// waiter is one caller parked in Reserve. granted is closed, with got set
// under the Runner's lock, when a release hands it a slot.
type waiter struct {
	user    string
	granted chan struct{}
	got     bool
}

// BusyError is a statement that waited MaxWait for a slot and got none. It
// is ErrBusy (errors.Is), with the wait said in its message.
type BusyError struct {
	Waited      time.Duration
	MaxInFlight int
}

func (e *BusyError) Error() string {
	return fmt.Sprintf("SQL on the copy is busy: waited %s and no query finished (%d run at once, and one at a time per person on the console or per server on the MySQL port); try again in a moment",
		e.Waited.Round(time.Second), e.MaxInFlight)
}

func (e *BusyError) Is(target error) bool { return target == ErrBusy }

// MaxWaiters is how many callers may wait for a slot at once.
func (r *Runner) MaxWaiters() int { return r.maxWaiters }

// MaxWait is how long a caller waits for a slot before it is refused;
// NoMaxWait when it waits for as long as it stays.
func (r *Runner) MaxWait() time.Duration { return r.maxWait }

// waitingNow is how many callers wait in Reserve (tests).
func (r *Runner) waitingNow() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.waiters)
}

// Release gives the slot back without running. Idempotent, and a no-op
// after Run, which releases on its own.
func (s *Slot) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.released {
		return
	}
	s.released = true
	s.r.release(s.user)
}

// Run runs job in this slot and releases it. job.User must be the user the
// slot was reserved for; a mismatch is a programming error and is refused as
// a WorkerError so it cannot pass silently. The pre-worker refusals (empty
// SQL, no local copy) still return before any process starts.
func (s *Slot) Run(ctx context.Context, job Job) (res Result, err error) {
	// Claimed in one step under the lock: a released slot holds no gate, and
	// a second concurrent Run on the same slot would run ungated too.
	s.mu.Lock()
	spent := s.released || s.running
	s.running = true
	s.mu.Unlock()
	if spent {
		return Result{}, &WorkerError{Err: errors.New("the slot was already used or released; reserve another")}
	}
	// Registered first so it runs last, after the slot is given back: the
	// standbys are counted against the free slots.
	ran := false
	defer func() {
		if ran {
			s.r.topUpStandbys()
		}
	}()
	defer func() {
		if err != nil && job.KeepSlot != nil && job.KeepSlot(err) {
			s.mu.Lock()
			s.running = false
			s.mu.Unlock()
			return
		}
		s.Release()
	}()
	if job.User != s.user {
		return Result{}, &WorkerError{Err: fmt.Errorf("job for user %q run in a slot reserved for %q", job.User, s.user)}
	}
	if strings.TrimSpace(job.SQL) == "" {
		return Result{}, &RefusedError{Reason: "the query is empty"}
	}
	if !localCopy(job.CopyDirs) {
		return Result{}, ErrCopyNotLocal
	}
	start := time.Now()
	ran = true
	// Run again in the order written, in this slot, when it ran out of
	// memory in the copy's own (Session.RetryOutOfMemoryInWrittenOrder).
	limits := job.Limits.withDefaults(s.r.limits)
	limits.Threads = s.r.threadsNow(limits.Threads)
	res, err = s.r.runWithWrittenOrderRetry(ctx, job, limits)
	if err == nil {
		res.Phases.Total = time.Since(start)
	}
	return res, err
}

// acquire takes a worker slot: the global one always, the user's when the
// job names a user.
// acquireLocked takes the global slot and user's; r.mu is held.
func (r *Runner) acquireLocked(user string) bool {
	return r.inFlight < r.maxInFlight && r.takeLocked(user)
}

// takeLocked is acquireLocked with the global slot already found free.
func (r *Runner) takeLocked(user string) bool {
	if user != "" {
		if r.busy[user] {
			return false
		}
		r.busy[user] = true
	}
	r.inFlight++
	return true
}

// grantLocked hands free slots to the waiters that can take one, the longest
// waiting first; r.mu is held. A waiter whose own slot is busy stays in line
// where it was.
func (r *Runner) grantLocked() {
	if len(r.waiters) == 0 || r.inFlight >= r.maxInFlight {
		return
	}
	kept := r.waiters[:0]
	for i, w := range r.waiters {
		if r.inFlight >= r.maxInFlight {
			// No slot left to hand out: the rest of the line stays as it is.
			kept = append(kept, r.waiters[i:]...)
			break
		}
		if r.acquireLocked(w.user) {
			w.got = true
			close(w.granted)
			continue
		}
		kept = append(kept, w)
	}
	clear(r.waiters[len(kept):])
	r.waiters = kept
}

func (r *Runner) release(user string) {
	r.mu.Lock()
	r.inFlight--
	if user != "" {
		delete(r.busy, user)
	}
	r.grantLocked()
	r.lookLocked()
	r.mu.Unlock()
}

// localCopy reports whether every copy directory is an absolute local path.
// An s3:// location is not local (filepath.IsAbs says so on every platform),
// and an empty list is a copy nowhere.
func localCopy(dirs []string) bool {
	if len(dirs) == 0 {
		return false
	}
	for _, d := range dirs {
		if strings.HasPrefix(d, "s3://") || !filepath.IsAbs(d) {
			return false
		}
	}
	return true
}

// errNotHandedOver: the job could not be written to the worker, so the
// worker never read it and the statement has not run. It is the ONLY failure
// after which a statement may be given to another worker: once the job is
// written, a worker that dies may have run it, and a statement that got a
// host out of memory must not quietly do it a second time.
var errNotHandedOver = errors.New("the job did not reach the worker")

// worker is one started worker process: its DuckDB open (or opening), blocked
// reading its job from stdin. It serves ONE job and exits, and is never handed
// a second one, unless it is one that stays (more): that one is handed its
// next job only after it has answered the last in full.
type worker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *cappedBuffer
	stderr *cappedBuffer
	// kill ends the process group: the timeout, a cancelled caller and a
	// result past its cap all go through it. Safe to call more than once,
	// and after the process is gone.
	kill context.CancelFunc
	// done is closed once the process has exited and its pipes are drained;
	// waitErr is its exit then. Wait is called in one place only, so a
	// worker that dies before it is used is reaped all the same.
	done    chan struct{}
	waitErr error
	// standby: started ahead of its statement, not for it (#2236).
	standby bool
	// used is set by the run this worker serves. A second hand-over is
	// refused: its stdout still holds the first statement's answer. A worker
	// that stays is cleared when it goes back to wait (keep), its stdout
	// taken.
	used atomic.Bool
	// more: the worker stays for another job after each one (#2084), so its
	// jobs say so and its stdin is left open. served counts the statements
	// it has answered; lent says it is counted in Runner.lent.
	more   bool
	served int
	lent   bool
	// resident is what the worker held after its last statement, 0 when not
	// known or when it has answered none.
	resident int64
	// fence is the worker's memory cgroup (#2226), nil when it runs without
	// one. oomKilled, set before done is closed, says the kernel stopped the
	// worker at that cgroup's ceiling.
	fence     *workerFence
	oomKilled bool
}

// startWorker starts a worker with no job. Nothing of a statement is in its
// environment or its arguments: the job goes in by stdin (run). memoryLimit
// sizes the worker's memory cgroup where the host gives one (#2226); a
// worker that cannot be started inside it is started without, as before.
func (r *Runner) startWorker(memoryLimit string) (*worker, error) {
	w, err := r.startFenced(memoryLimit)
	if err == nil {
		w.more = r.workerStatements > 1
		r.started.Add(1)
	}
	return w, err
}

func (r *Runner) startFenced(memoryLimit string) (*worker, error) {
	exe := r.exe
	if exe == "" {
		var err error
		if exe, err = workerExe(); err != nil {
			return nil, fmt.Errorf("locate the worker executable: %w", err)
		}
	}
	args := r.args
	if args == nil {
		args = []string{WorkerCommand}
	}
	if r.fence.root == "" {
		return r.startWorkerProcess(exe, args, nil)
	}
	wf, err := r.fence.make(memoryLimit)
	if err == nil {
		var w *worker
		if w, err = r.startWorkerProcess(exe, args, wf); err == nil {
			r.noteFence(nil)
			return w, nil
		}
		wf.close()
		err = fmt.Errorf("start the worker in its cgroup: %w", err)
	}
	// Noted only once the worker has started without its cgroup: a worker
	// that cannot start either way failed for a reason of its own.
	w, startErr := r.startWorkerProcess(exe, args, nil)
	if startErr == nil {
		r.noteFence(err)
	}
	return w, startErr
}

// startWorkerProcess is the package's startWorkerProcess at r.workerNice
// steps below this process (#3321).
func (r *Runner) startWorkerProcess(exe string, args []string, wf *workerFence) (*worker, error) {
	return startWorkerProcess(exe, args, wf, func(start func() error) error {
		niceErr, err := startLowered(r.workerNice, start)
		if err == nil {
			// Only a worker that started says anything about its
			// priority: one that did not start has a reason of its own.
			r.noteNice(niceErr)
		}
		return err
	})
}

// noteNice logs, once per change, that workers run at this process's CPU
// priority (err) or are lowered again (nil after an error).
func (r *Runner) noteNice(err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	r.spillMu.Lock()
	changed := msg != r.niceLastError
	first := err == nil && !r.niceSaid
	if err == nil {
		r.niceSaid = true
	}
	r.niceLastError = msg
	r.spillMu.Unlock()
	switch {
	case first && !changed:
		// The first worker, lowered: said once, so the log shows the
		// setting at work and not only its failures.
		slog.Info("sql on the copy: statements run at a lower CPU priority than this process", "nice_step", r.workerNice, "setting", WorkerNiceEnv)
	case !changed:
	case err != nil:
		slog.Warn("sql on the copy: statements run at the same CPU priority as this process, so a heavy one can slow the work it does next to them", "reason", msg, "setting", WorkerNiceEnv)
	default:
		slog.Info("sql on the copy: statements run at a lower CPU priority than this process again", "nice_step", r.workerNice)
	}
}

// startWorkerProcess starts one worker process and, when wf is given, moves
// it into that cgroup before returning it. wf is removed when the process
// exits. launch, when given, runs the process start it is handed (startLowered
// through Runner.startWorkerProcess); nil starts it directly.
func startWorkerProcess(exe string, args []string, wf *workerFence, launch func(start func() error) error) (*worker, error) {
	// The process is tied to its own context, not to a statement's: the
	// statement's deadline does not exist yet when a worker starts.
	wctx, kill := context.WithCancel(context.Background())
	cmd := exec.CommandContext(wctx, exe, args...)
	cmd.Env = childEnv()
	stdin, err := cmd.StdinPipe()
	if err != nil {
		kill()
		return nil, fmt.Errorf("stdin: %w", err)
	}
	setProcessGroup(cmd)
	// Kill the whole process group: DuckDB's worker threads belong to the
	// child, and a plain Kill of the leader is enough for them, but a group
	// kill also covers anything the child might spawn.
	cmd.Cancel = func() error { return killProcessGroup(cmd.Process) }
	// If the group kill somehow leaves the pipes open, stop waiting on them.
	cmd.WaitDelay = 5 * time.Second
	w := &worker{cmd: cmd, stdin: stdin, kill: kill, done: make(chan struct{}), fence: wf,
		// Until a job arms it (run), stdout takes nothing: a worker has
		// nothing to say before its job.
		stdout: &cappedBuffer{},
		// stderr is diagnostics: past its cap the rest is dropped, never a
		// reason to fail the child.
		stderr: &cappedBuffer{max: 64 << 10, drop: true},
	}
	cmd.Stdout, cmd.Stderr = w.stdout, w.stderr
	if launch == nil {
		launch = func(start func() error) error { return start() }
	}
	if err := launch(cmd.Start); err != nil {
		kill()
		return nil, fmt.Errorf("start: %w", err)
	}
	go func() {
		w.waitErr = cmd.Wait()
		// Release the context whatever ended the process.
		kill()
		if wf != nil {
			// The process is gone: its cgroup's counters are final, and the
			// cgroup can go.
			w.oomKilled = wf.oomKilled()
			wf.close()
		}
		close(w.done)
	}()
	if wf != nil {
		// Before the worker is given anything to do. One that cannot be
		// moved is stopped: it is not handed a job outside its ceiling as if
		// it were inside.
		err := intoFence(wf, cmd.Process.Pid)
		if errors.Is(err, syscall.ESRCH) {
			// Already gone: a worker that died at its start, which its exit
			// reports as it always did. Not a cgroup that failed.
			return w, nil
		}
		if err != nil {
			kill()
			<-w.done
			return nil, fmt.Errorf("move it into its cgroup: %w", err)
		}
	}
	return w, nil
}

// marshalJob is the job as the worker reads it. A job that asks for its views
// (ViewsFor) carries none: the worker asks once it has parsed the statement.
func marshalJob(job Job, limits Limits, spill spillSpec, spool string, more bool) ([]byte, error) {
	asking := job.ViewsFor != nil
	viewsSQL := job.ViewsSQL
	if asking {
		viewsSQL = ""
	}
	return json.Marshal(wireJob{
		CopyDirs: allowedDirs(job.CopyDirs), ViewsSQL: viewsSQL, AskViews: asking, SQL: job.SQL, NoFileReaders: job.NoFileReaders, Schema: job.Schema,
		TimeZone: job.Session.TimeZone, MySQLClock: job.Session.MySQLClock, MySQLSpatial: job.Session.MySQLSpatial, BinaryBase64: job.Session.MySQLText, SelectLimit: job.Session.SelectLimit, KeepJoinOrder: job.Session.KeepJoinOrder, PostgresRules: job.Session.PostgresRules, PostgresNames: job.Session.PostgresNames,
		MaxCells: job.Session.MaxCells, CellsFloorRows: job.Session.CellsFloorRows,
		JoinNDV: job.Session.joinNDV(), SkipCommonSubplan: job.Session.SkipCommonSubplan, TryConnectedJoinOrder: job.Session.TryConnectedJoinOrder, JoinOrderByShape: job.Session.JoinOrderByShape,
		ImpliedInFilters: job.Session.ImpliedInFilters, Threads: limits.Threads, MemoryLimit: limits.MemoryLimit, MaxRows: limits.MaxRows,
		MaxResultBytes: limits.MaxResultBytes, TimeoutNS: int64(limits.Timeout),
		SpillDir: spill.Dir, SpillMaxBytes: spill.MaxBytes, More: more,
		SpoolDir: spool, SpoolMaxBytes: spoolMax(spool, limits),
		SpatialFile: job.Spatial.File, SpatialUnavailable: job.Spatial.Unavailable,
	})
}

// spoolMax is the spool's cap the worker is told: none without a directory
// to write it in.
func spoolMax(dir string, limits Limits) int64 {
	if dir == "" {
		return 0
	}
	return limits.SpoolMaxBytes
}

func (r *Runner) spawn(ctx context.Context, job Job, limits Limits) (Result, error) {
	spill, noSpill := r.makeSpill(limits.MemoryLimit)
	if spill.Dir != "" {
		// Once run has returned nothing writes here any more: the worker
		// has exited (a group kill at the timeout included), or it is one
		// that stays and has closed the statement's DuckDB, which it does
		// before it writes the result.
		defer func() {
			if err := os.RemoveAll(spill.Dir); err != nil {
				slog.Warn("sql on the copy: could not remove a statement's spill directory", "dir", spill.Dir, "error", err)
			}
		}()
	}
	// A result past MaxResultBytes may go to a file (Limits.SpoolMaxBytes),
	// in a directory of its own: the spill directory goes with the worker,
	// and a spooled result outlives it, until the caller closes it. Removed
	// here unless the result is handed over spooled; a directory that cannot
	// be made only means the result is refused past the cap, as before.
	spoolDir := ""
	release := func() {}
	if limits.SpoolMaxBytes > limits.MaxResultBytes && limits.MaxResultBytes > 0 {
		rel, err := r.reserveSpool(limits.SpoolMaxBytes)
		if err == nil {
			var d string
			if d, err = os.MkdirTemp(r.spillRoot, spoolPrefix); err == nil {
				spoolDir, release = d, rel
				if r.afterSpoolDir != nil {
					r.afterSpoolDir(d)
				}
			} else {
				rel()
				err = fmt.Errorf("could not make a folder under %s: %w", r.spillRoot, err)
			}
		}
		r.noteSpool(err)
	}
	handedOver := false
	if spoolDir != "" {
		defer func() {
			if handedOver {
				return
			}
			if err := os.RemoveAll(spoolDir); err != nil {
				slog.Warn("sql on the copy: could not remove a statement's result file", "dir", spoolDir, "error", err)
			}
			release()
		}()
	}
	// finish hands a spooled result over with its file open (openSpool),
	// which from then on is the caller's to close.
	// A refusal or an engine error is the one text a client reads from the
	// engine: the host's folders are taken out of it here (#3096).
	finish := func(res Result, err error) (Result, error) {
		if err != nil {
			return res, hideHostPathsInError(err, r.hostRoots(job, spill, spoolDir))
		}
		if !res.spooled {
			return res, nil
		}
		if spoolDir == "" {
			return Result{}, &WorkerError{Err: errors.New("the worker wrote its result to a file it was given no folder for")}
		}
		sp, err := openSpool(spoolDir, res.spoolRows, release)
		if err != nil {
			return Result{}, &WorkerError{Err: err}
		}
		handedOver = true
		res.Rows, res.Spool = nil, sp
		return res, nil
	}
	// Every worker of a Runner stays or none does, so the job can say which
	// before the worker is known.
	in, err := marshalJob(job, limits, spill, spoolDir, r.workerStatements > 1)
	if err != nil {
		return Result{}, &WorkerError{Err: err}
	}
	if err := ctx.Err(); err != nil {
		// Already cancelled: report the cancel, not a worker that failed.
		return Result{}, err
	}
	if w := r.takeStandby(limits.MemoryLimit); w != nil {
		// Its replacement starts now, while this statement runs.
		r.topUpStandbys()
		if r.beforeHandOver != nil {
			r.beforeHandOver(w)
		}
		res, err := r.run(ctx, w, time.Now(), in, job.ViewsFor, limits, spill, noSpill)
		if !errors.Is(err, errNotHandedOver) {
			if err == nil {
				// Opening DuckDB was paid before this statement arrived.
				res.Phases.Open = 0
				res.Phases.Standby = true
			}
			r.standbyUsed.Add(1)
			return finish(res, err)
		}
		// The standby was gone before it read the job, so the statement
		// has not run anywhere: start a worker for it, as if there had
		// been no standby.
		r.noteStandbyDeath(w)
	}
	// A worker started for this statement: starting it is part of the
	// statement's cost (Phases.Spawn).
	began := time.Now()
	// A worker that stays is already counted among the lent: by takeStandby
	// when it found none waiting, or passed on by the one that was gone
	// before it read the job.
	stays := r.workerStatements > 1
	w, err := r.startWorker(limits.MemoryLimit)
	if err != nil {
		if stays {
			r.mu.Lock()
			r.lent--
			r.mu.Unlock()
		}
		return Result{}, &WorkerError{Err: err}
	}
	w.lent = stays
	return finish(r.run(ctx, w, began, in, job.ViewsFor, limits, spill, noSpill))
}

// run hands the job to w and waits for its answer. The statement's timeout
// starts here, when the job is handed over, not when the process started.
// began is when this statement started paying for the worker: before the
// start for a worker started for it. It returns only after the process has
// exited, or, for a worker that stays (#2084), once that worker has answered
// in full, closed the statement's DuckDB and gone back to wait.
func (r *Runner) run(ctx context.Context, w *worker, began time.Time, in []byte, viewsFor func(Refs) (string, error), limits Limits, spill spillSpec, noSpill error) (Result, error) {
	if w.used.Swap(true) {
		return Result{}, &WorkerError{Err: errors.New("the worker was already handed a job; start another"), PID: w.cmd.Process.Pid}
	}
	// Whatever happens below, the process does not outlive this call, unless
	// it answered and was kept for the next statement.
	// passOn: the worker is gone and its statement has not run, so the
	// worker started for it next inherits this one's count among the lent.
	kept, passOn := false, false
	defer func() {
		if kept {
			return
		}
		r.notLent(w, passOn)
		w.kill()
		<-w.done
	}()
	cctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	// On timeout or cancel, kill the worker's process group.
	stop := context.AfterFunc(cctx, w.kill)
	defer stop()

	asking := viewsFor != nil
	var firstLine chan []byte
	if asking {
		firstLine = make(chan []byte, 1)
	}
	// A worker that stays does not exit to say it is done: the end of its
	// result line does.
	var lineEnds chan struct{}
	if w.more {
		lineEnds = make(chan struct{}, 2)
	}
	stdoutMax := limits.MaxResultBytes
	if stdoutMax > 0 {
		stdoutMax = min(stdoutMax, math.MaxInt64-resultEnvelopeBytes) + resultEnvelopeBytes
	}
	w.stdout.arm(stdoutMax, func() { _ = killProcessGroup(w.cmd.Process) }, firstLine, lineEnds)
	// wrote receives the result of writing the job, once.
	wrote := make(chan error, 1)

	if w.fence != nil {
		// The ceiling for THIS statement's memory: a worker started ahead of
		// it (#2236) has waited under the default. A cgroup that is gone is
		// a worker that died, which its exit reports below.
		if err := w.fence.resize(limits.MemoryLimit); err != nil && !errors.Is(err, os.ErrNotExist) {
			r.noteFence(fmt.Errorf("set the statement's memory ceiling: %w", err))
		}
	}

	pid := w.cmd.Process.Pid
	if r.onStart != nil {
		r.onStart(pid)
	}
	var waitErr error
	// answered: the worker wrote its whole result and is still running.
	answered := false
	var refused error
	if w.more {
		answered, waitErr, refused = converse(w, in, wrote, firstLine, lineEnds, viewsFor)
	} else if asking {
		var askErr error
		waitErr, askErr = answerAsk(w, in, wrote, firstLine, viewsFor)
		if askErr != nil && ctx.Err() == nil && cctx.Err() == nil {
			return Result{}, &WorkerError{Err: askErr, PID: pid, Stderr: w.stderr.text()}
		}
	} else {
		// Written from its own goroutine: a statement can be larger than
		// the pipe's buffer, and a worker that dies before reading it must
		// not leave this write blocked. Closed after it: this worker gets
		// no second message.
		go func() {
			_, err := w.stdin.Write(in)
			wrote <- err
			_ = w.stdin.Close()
		}()
		<-w.done
		waitErr = w.waitErr
	}

	switch {
	case ctx.Err() != nil:
		return Result{}, ctx.Err()
	case errors.Is(cctx.Err(), context.DeadlineExceeded):
		return Result{}, &TimeoutError{Limit: limits.Timeout, PID: pid}
	case w.stdout.didOverflow():
		return Result{}, ErrResultTooLarge
	}
	var raw []byte
	if answered {
		// The worker read the job, or it would not have answered. Its stdout
		// is taken whole and left empty and closed to it: it has nothing to
		// say until its next job.
		raw = w.stdout.take()
	} else {
		// The process has exited, so the write of the job has returned. If
		// it failed, the worker never had the whole job and so never ran
		// it: a standby that was gone before its statement. (For a worker
		// started for the statement the same failure is reported below,
		// with its stderr.)
		if err := <-wrote; err != nil && w.standby {
			// The statement goes to a worker started for it, which takes
			// this one's place among the slots' workers.
			passOn = true
			return Result{}, fmt.Errorf("%w: %v", errNotHandedOver, err)
		}
		// The process has exited and its pipes are drained (done is
		// closed), so nothing writes to the buffers any more.
		raw = w.stdout.buf.Bytes()
	}

	spawnTook := time.Since(began)
	decodeStart := time.Now()
	var out wireResult
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	err := dec.Decode(&out)
	if err == nil && out.Ask != nil {
		// The question came first; the result follows it.
		out = wireResult{}
		err = dec.Decode(&out)
	}
	// Kept for the next statement only when this one ended by the worker's
	// own account: it answered, the answer reads, its session did not fail,
	// and nothing set out to kill it (stop reports false once the timeout or
	// the caller's cancel has).
	if answered && r.beforeKeep != nil {
		r.beforeKeep(w)
	}
	if answered && err == nil && (out.Error == nil || out.Error.Kind != errSession || refused != nil) && stop() {
		kept = r.keep(w, out.ResidentBytes, limits.MemoryLimit)
	}
	if refused != nil {
		// The statement's views were refused while they were built. The
		// worker was told and ended the statement; the refusal is the answer.
		return Result{}, &WorkerError{Err: refused, PID: pid, Stderr: w.stderr.text()}
	}
	if err != nil {
		if w.oomKilled {
			// The kernel stopped the worker at its own ceiling (#2226): the
			// statement ran out of memory, the worker did not fail.
			// The worker said on stderr whether the join check had it run
			// in the order written (joinOrderWrittenLine).
			stderr := w.stderr.text()
			if _, order, ok := strings.Cut(stderr, joinOrderConnectedLine); ok {
				order, _, _ = strings.Cut(order, "\n")
				slog.Info("sql on the copy: a statement run with its tables in a connected order ran out of memory and was stopped", "order", order)
			}
			return Result{}, &QueryError{Message: oomFenceMessage, ranWrittenOrder: strings.Contains(stderr, joinOrderWrittenLine)}
		}
		if waitErr != nil {
			err = fmt.Errorf("%w (no result: %v)", waitErr, err)
		} else {
			err = fmt.Errorf("unreadable result: %w", err)
		}
		return Result{}, &WorkerError{Err: err, PID: pid, Stderr: w.stderr.text()}
	}
	logJoinOrderByShapeNote(out)
	logImpliedInFilters(out)
	logSemijoinFilters(out)
	logSpatialNote(out)
	if out.Error != nil {
		switch out.Error.Kind {
		case errRefused:
			return Result{}, &RefusedError{Reason: out.Error.Message}
		case errQuery:
			if out.JoinOrder == joinOrderConnected {
				// Not the engine's text: even its first line can quote a
				// row's value (a failed cast). The caller gets the error.
				slog.Info("sql on the copy: a statement run with its tables in a connected order failed in the engine",
					"order", out.JoinOrderTables)
			}
			qe := engineError(out, spill, noSpill)
			if out.SpatialNote != "" {
				qe.Message += "\n" + spatialHint
			}
			return Result{}, qe
		case errTooLarge:
			return Result{}, ErrResultTooLarge
		case errJoinTooBig:
			logConnectedOrderNote(out)
			return Result{}, &JoinTooBigError{Reason: out.Error.Message}
		case errSpool:
			// The result file could not be written (a full disk, its folder
			// gone): the server's trouble, not the statement's. Answered as a
			// result too large, which the port sends to MySQL.
			slog.Warn("sql on the copy: a large result could not be written to its file; it is answered as too large", "error", out.Error.Message)
			return Result{}, fmt.Errorf("%w: %s", ErrResultTooLarge, out.Error.Message)
		default:
			return Result{}, &WorkerError{Err: errors.New(out.Error.Message), PID: pid, Stderr: w.stderr.text()}
		}
	}
	res := Result{Columns: out.Columns, Rows: out.Rows, Truncated: out.Truncated, CutByCells: out.CutByCells,
		TruncatedCells: out.TruncatedCells, TruncatedBinary: out.TruncatedBinary, Elapsed: time.Duration(out.ElapsedNS),
		JoinOrderWritten: out.JoinOrder == joinOrderWritten, JoinCheckSkipped: out.JoinCheckSkipped,
		Phases: Phases{
			Open: time.Duration(out.OpenNS), Lockdown: time.Duration(out.LockdownNS),
			Views: time.Duration(out.ViewsNS), Query: time.Duration(out.ElapsedNS),
			Spawn: spawnTook, Decode: time.Since(decodeStart),
		}}
	res.JoinOrderByShape = out.JoinOrderByShape
	res.ImpliedInFilters = out.ImpliedInFilters
	res.SemijoinFilters = out.SemijoinFilters
	if out.JoinOrderByShape == JoinOrderByShapeConnected {
		slog.Info("sql on the copy: a statement whose FROM is a list of tables ran with its tables in a connected order, picked by the shape of its FROM before it ran",
			"order", out.JoinOrderTables)
	}
	if out.JoinOrder == joinOrderConnected {
		res.JoinOrderConnected = out.JoinOrderTables
		slog.Info("sql on the copy: a statement whose joins were estimated far past their inputs in the copy's order and in the order written ran with its tables in a connected order",
			"order", out.JoinOrderTables)
	}
	if out.Spooled {
		res.spooled, res.spoolRows, res.Rows = true, out.SpoolRows, nil
	} else if res.Rows == nil {
		res.Rows = [][]any{}
	}
	return res, nil
}

// answerAsk runs a worker that asks for its views (Job.ViewsFor): it sends
// the job, waits for the worker's first line, and when that line is the
// question it answers with the script ViewsFor returns. A first line that is
// not a question is the result itself (a statement the worker refused, a
// session that failed before asking), and a worker that exits without a
// line answers nothing: either way stdin is closed and the run ends as
// usual. The second error is a failure of the exchange itself; a killed
// worker (timeout, cancel) is reported by the caller from the contexts.
func answerAsk(w *worker, job []byte, wrote chan<- error, firstLine <-chan []byte, viewsFor func(Refs) (string, error)) (waitErr, askErr error) {
	// The job is written from its own goroutine: a statement can be larger
	// than the pipe's buffer, and a worker that dies before reading it must
	// not leave this write blocked.
	go func() {
		_, err := w.stdin.Write(job)
		wrote <- err
		if err != nil {
			_ = w.stdin.Close()
		}
	}()
	exited := func() error {
		<-w.done
		return w.waitErr
	}
	select {
	case line := <-firstLine:
		var q wireResult
		if err := json.Unmarshal(line, &q); err != nil || q.Ask == nil {
			_ = w.stdin.Close()
			return exited(), nil
		}
		script, err := viewsFor(*q.Ask)
		if err != nil {
			w.kill()
			_ = w.stdin.Close()
			<-w.done
			return nil, fmt.Errorf("build the views for the statement: %w", err)
		}
		answer, err := json.Marshal(wireViews{ViewsSQL: script})
		if err != nil {
			w.kill()
			_ = w.stdin.Close()
			<-w.done
			return nil, err
		}
		// A write that fails means the worker is gone; its exit says why.
		_, _ = w.stdin.Write(answer)
		_ = w.stdin.Close()
		return exited(), nil
	case <-w.done:
		return w.waitErr, nil
	}
}

// converse is a statement's exchange with a worker that stays (#2084): the
// job, the worker's question and its answer when the job asks for its views,
// and the result. Nothing closes the worker's stdin, and the worker does not
// exit: answered says its whole result line has arrived. A worker that exits
// instead (killed at the timeout, by the caller, by the kernel, or one that
// failed) is reported by its exit, as for a worker that serves one job.
//
// refused is the error of a ViewsFor that had no script to give. The worker
// is told (wireViews.Refused) and ends the statement with a result nobody
// reads, so it is still fit for the next one.
func converse(w *worker, job []byte, wrote chan<- error, firstLine <-chan []byte, lineEnds <-chan struct{}, viewsFor func(Refs) (string, error)) (answered bool, waitErr, refused error) {
	// From its own goroutine, for the reasons answerAsk gives.
	go func() {
		_, err := w.stdin.Write(job)
		wrote <- err
		if err != nil {
			_ = w.stdin.Close()
		}
	}()
	// The result is the first line, or the second when the first is the
	// worker's question.
	lines := 1
	if viewsFor != nil {
		select {
		case line := <-firstLine:
			var q wireResult
			if err := json.Unmarshal(line, &q); err == nil && q.Ask != nil {
				lines = 2
				script, err := viewsFor(*q.Ask)
				v := wireViews{ViewsSQL: script}
				if err != nil {
					v, refused = wireViews{Refused: true}, fmt.Errorf("build the views for the statement: %w", err)
				}
				answer, err := json.Marshal(v)
				if err != nil {
					// Not sent: the worker waits for an answer that will not
					// come, so it is stopped.
					w.kill()
					<-w.done
					return false, w.waitErr, err
				}
				// A write that fails means the worker is gone; its exit says
				// why.
				_, _ = w.stdin.Write(answer)
			}
		case <-w.done:
			return false, w.waitErr, nil
		}
	}
	for range lines {
		select {
		case <-lineEnds:
		case <-w.done:
			return false, w.waitErr, refused
		}
	}
	return true, nil, refused
}

// keep puts a worker that has just answered back among the waiting ones, for
// the next statement, and reports whether it did. It does not when the worker
// has served its statements or holds too much between them (retire), when
// the Runner is closed, or when the worker has died meanwhile: the caller
// then stops it. There is room for it by construction: it was counted as
// lent while it was out, and waiting and lent workers together never pass
// mostLocked (takeStandby, spawn and addStandby keep that), unless the count
// was lowered meanwhile (SetMaxInFlight): then it is not kept.
func (r *Runner) keep(w *worker, resident int64, memoryLimit string) bool {
	w.served++
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.lent {
		w.lent = false
		r.lent--
	}
	if retire(w.served, r.workerStatements, resident, memoryLimit) || r.closed {
		return false
	}
	if len(r.standbys)+r.lent >= r.mostLocked() {
		// The count was lowered while it was out (SetMaxInFlight): its slot
		// is no longer there.
		return false
	}
	select {
	case <-w.done:
		return false
	default:
	}
	w.standby = true
	w.resident = resident
	// What it said while it ran that statement was that statement's: the
	// next one's failure must not be reported with it.
	w.stderr.reset()
	w.used.Store(false)
	r.standbys = append(r.standbys, w)
	r.standbyNote = ""
	r.touchStandbysLocked()
	return true
}

// notLent takes a worker that will not come back out of the count of those
// that are out with a statement. With passOn the count stays as it is, for
// the worker that is started in its place.
func (r *Runner) notLent(w *worker, passOn bool) {
	r.mu.Lock()
	if w.lent {
		w.lent = false
		if !passOn {
			r.lent--
		}
	}
	r.mu.Unlock()
}

// takeStandby returns a standby worker for a statement, or nil when there is
// none: the statement then starts its own. A standby found dead is dropped
// here and never handed over.
//
// memoryLimit is the statement's. A kept worker that holds too much for it
// (retireResident) is stopped instead of handed over: what it holds counts
// against the statement's memory cgroup, which is sized from that limit, and
// a worker kept after a statement with a large limit could be over the
// ceiling of one with a small limit before it ran anything.
//
// With workers that stay (#2084) the statement's place among the slots'
// workers is counted here in every case, in the same step that found a
// worker or none: counted later, a top-up could add a worker in between and
// the slot would have two.
func (r *Runner) takeStandby(memoryLimit string) *worker {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.standbys) > 0 {
		// The oldest first: it has had the longest to finish opening, and
		// the newest may have started a moment ago.
		w := r.standbys[0]
		r.standbys[0] = nil
		r.standbys = r.standbys[1:]
		select {
		case <-w.done:
			r.standbyDiedLocked(w)
			continue
		default:
		}
		if w.stdout.didOverflow() {
			// It wrote before it had a job, which no worker does. Its
			// stdout is spent, so it could run a statement and not answer.
			w.kill()
			r.standbyDiedLocked(w)
			continue
		}
		if w.resident > retireResident(memoryLimit) {
			// Not a death: it is stopped on purpose, off this statement.
			go stopStandby(w)
			continue
		}
		r.standbyDeaths, r.standbyNote = 0, ""
		r.touchStandbysLocked()
		if w.more {
			// Out with a statement, and still one of the slots' workers.
			w.lent = true
			r.lent++
		}
		return w
	}
	if r.workerStatements > 1 {
		// For the worker spawn starts for the statement.
		r.lent++
	}
	return nil
}

// topUpStandbys starts standbys up to one per slot. It runs when a statement
// takes one and after every statement, so an install nobody runs SQL on never
// starts one, and starting them never delays a statement: it happens off the
// caller.
//
// One per slot, not per FREE slot: the replacement starts while the statement
// that took a standby is still running, so statements that follow each other
// closely find one that has finished opening. Measured on a c7g.2xlarge with
// capture running, a standby that waits holds about 11 MB of private memory
// (26 MB counting its share of the binary's pages), against the memory limit
// of up to 2 GB a running statement has. The statements running at once are
// still at most mostLocked; the standbys add that small, fixed amount.
func (r *Runner) topUpStandbys() {
	if !r.standby {
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.topUps.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.topUps.Done()
		for r.addStandby() {
		}
	}()
}

// addStandby starts one standby if there is a free slot without one, and
// reports whether it did.
func (r *Runner) addStandby() bool {
	r.mu.Lock()
	r.pruneStandbysLocked()
	want := !r.closed && time.Now().After(r.standbyOffUntil) && len(r.standbys)+r.lent < r.mostLocked()
	r.mu.Unlock()
	if !want {
		return false
	}
	// A standby does not know its statement: it waits under the default
	// ceiling and gets the statement's own at the handover (run).
	w, err := r.startWorker(r.limits.MemoryLimit)
	if err != nil {
		// Not a failed statement: the next one starts its own worker, and
		// that start reports the error if it is still there.
		r.noteStandby("could not start a standby worker; statements start their own", err)
		return false
	}
	r.mu.Lock()
	// Counted again: another top-up may have added one while this started.
	if r.closed || len(r.standbys)+r.lent >= r.mostLocked() {
		r.mu.Unlock()
		stopStandby(w)
		return false
	}
	w.standby = true
	r.standbys = append(r.standbys, w)
	r.standbyNote = ""
	r.touchStandbysLocked()
	r.mu.Unlock()
	return true
}

// pruneStandbysLocked drops standbys that died while they waited.
func (r *Runner) pruneStandbysLocked() {
	live := r.standbys[:0]
	for _, w := range r.standbys {
		select {
		case <-w.done:
			r.standbyDiedLocked(w)
		default:
			live = append(live, w)
		}
	}
	for i := len(live); i < len(r.standbys); i++ {
		r.standbys[i] = nil
	}
	r.standbys = live
}

// standbyDiedLocked counts a worker that died while it waited for a
// statement (one started ahead, or one kept after answering), and stops
// starting them ahead for a while after too many in a row.
//
// w is the worker that died; how it ended (its exit and the end of its
// stderr, where a worker says what went wrong before its job) is kept for
// the log.
func (r *Runner) standbyDiedLocked(w *worker) {
	r.standbyDeaths++
	select {
	case <-w.done:
		r.standbyLastDeath = fmt.Sprintf("pid %d: %v", w.cmd.Process.Pid, w.waitErr)
		if tail := strings.TrimSpace(w.stderr.text()); tail != "" {
			if len(tail) > 300 {
				tail = tail[len(tail)-300:]
			}
			r.standbyLastDeath += "; stderr: " + tail
		}
	default:
		r.standbyLastDeath = fmt.Sprintf("pid %d: it wrote to stdout before it had a job", w.cmd.Process.Pid)
	}
	if r.standbyDeaths >= standbyMaxDeaths {
		r.standbyDeaths = 0
		r.standbyOffUntil = time.Now().Add(standbyOffFor)
		go r.noteStandby(fmt.Sprintf("%d standby workers in a row ended before they were used; none is started for %s, and statements start their own. The last one, %s",
			standbyMaxDeaths, standbyOffFor, r.standbyLastDeath), nil)
	}
}

func (r *Runner) noteStandbyDeath(w *worker) {
	r.mu.Lock()
	r.standbyDiedLocked(w)
	r.mu.Unlock()
}

// touchStandbysLocked restarts the idle clock: a statement used a standby, or
// one was added after a statement.
func (r *Runner) touchStandbysLocked() {
	if r.standbyTimer == nil {
		r.standbyTimer = time.AfterFunc(r.standbyIdle, r.stopStandbys)
		return
	}
	r.standbyTimer.Reset(r.standbyIdle)
}

// stopStandbys stops every waiting standby. A statement that arrives later
// starts its own worker, and standbys come back after it.
func (r *Runner) stopStandbys() {
	r.mu.Lock()
	ws := r.standbys
	r.standbys = nil
	r.mu.Unlock()
	for _, w := range ws {
		stopStandby(w)
	}
}

// stopStandby ends a worker that waits for a job, and waits for it:
// closing its stdin is how it is told, and the kill is for one that does not
// listen.
func stopStandby(w *worker) {
	_ = w.stdin.Close()
	select {
	case <-w.done:
	case <-time.After(5 * time.Second):
		w.kill()
		<-w.done
	}
}

// noteStandby logs a change in the standbys' state once, not once per
// statement. A standby that is taken alive, or added, clears what was last
// said, so the same trouble coming back later is said again.
func (r *Runner) noteStandby(msg string, err error) {
	key := msg
	if err != nil {
		key += ": " + err.Error()
	}
	r.mu.Lock()
	same := r.standbyNote == key
	r.standbyNote = key
	r.mu.Unlock()
	if same {
		return
	}
	if err != nil {
		slog.Warn("sql on the copy: "+msg, "error", err)
		return
	}
	slog.Warn("sql on the copy: " + msg)
}

// Close stops the standby workers and starts no more. Statements still run
// after it, each on a worker of its own. A Runner with Config.Standby must be
// closed when it is no longer used; without Close its standbys still end when
// this process does, since their stdin closes with it.
func (r *Runner) Close() {
	r.mu.Lock()
	r.closed = true
	if r.standbyTimer != nil {
		r.standbyTimer.Stop()
	}
	r.mu.Unlock()
	// A top-up that was starting a worker sees closed and stops it; after
	// this none is in flight and none starts.
	r.topUps.Wait()
	r.stopStandbys()
}

// childEnv is the scrubbed environment the worker gets: what a process and
// an in-memory DuckDB need to start, and the worker marker. No credentials,
// no DSNs, no AWS variables: the worker has no network and no business with
// them, and a scrubbed environment is one less thing a query could read
// back (DuckDB 1.4.5 has no getenv function, but the rule does not depend on
// that staying true).
//
// BINTRAIL_DUCKDB_EXTENSION_DIR is not kept either (#3683). A worker that is
// to load an extension gets its file found in this, the parent, process
// (duckdbext.Probe) and passed in its request (Job.Spatial), never re-read
// from the environment here. HOME is
// kept but may already be the temporary folder duckdbutil.LoadHTTPFS moved
// it to, which duckdbext refuses as an extension folder.
func childEnv() []string {
	keep := map[string]bool{"PATH": true, "HOME": true, "TMPDIR": true, "TMP": true, "TEMP": true,
		"SYSTEMROOT": true, "USERPROFILE": true,
		// A directory, for the worker's memory samples (memlog.go).
		WorkerMemoryLogEnv: true}
	var env []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if keep[k] {
			env = append(env, kv)
		}
	}
	return append(env, workerEnv+"=1")
}

// allowedDirs is what the worker admits: each copy directory as given (the
// views script names files under that spelling) plus, when it is a symbolic
// link, the directory it resolves to, since DuckDB compares path text.
func allowedDirs(dirs []string) []string {
	out := make([]string, 0, len(dirs))
	seen := map[string]bool{}
	add := func(d string) {
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	for _, d := range dirs {
		add(d)
		real, err := filepath.EvalSymlinks(d)
		if err != nil {
			continue
		}
		add(real)
		// A table carried forward through the store (carrystore, #3747) is
		// a symbolic link in its snapshot to a file in the store of the
		// snapshots folder, and DuckDB checks the path a link leads to. So
		// the store's folder for this one (the same schema, of the same
		// server) is admitted with it, and nothing wider. It is admitted
		// whether or not it is there yet: the first carry makes it, and a
		// statement may start before that and read after.
		if st, ok := carrystore.DirFor(real); ok {
			add(st)
		}
	}
	return out
}

// cappedBuffer collects a pipe up to max bytes. Past it, with drop set the
// rest is discarded (diagnostics); otherwise the writer reports an error
// (which stops exec's copy goroutine) and fires onOverflow, which kills the
// child so it does not block forever on a pipe nobody reads.
//
// exec's copy goroutine writes to it from the moment the process starts, and
// a worker's stdout learns its cap only when the job is handed over (arm), so
// the fields are guarded by mu. buf is read without it only once the process
// has exited and its pipes are drained.
type cappedBuffer struct {
	mu         sync.Mutex
	buf        bytes.Buffer
	max        int64
	drop       bool
	overflowed bool
	onOverflow func()
	// firstLine, when set, receives a copy of the first newline-terminated
	// line once it has been written (the worker's question, #2029). The line
	// stays in buf.
	firstLine chan []byte
	scanned   int
	lineSent  bool
	// lineEnds, when set, is told of every newline written (#2084): a worker
	// that stays ends each message with one and does not exit to say so. A
	// tell that finds it full is dropped; a job expects two lines at most.
	lineEnds chan struct{}
}

// arm sets what a job allows this buffer: its cap, what to do past it, and
// where the first line goes.
func (c *cappedBuffer) arm(max int64, onOverflow func(), firstLine chan []byte, lineEnds chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.max, c.onOverflow, c.firstLine, c.lineEnds = max, onOverflow, firstLine, lineEnds
	// A child that wrote before its job overflowed this buffer while it had
	// no cap and nothing to call: act on it now, or the child is left
	// running until the statement's timeout.
	if c.overflowed && onOverflow != nil {
		onOverflow()
	}
}

func (c *cappedBuffer) didOverflow() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.overflowed
}

// reset empties the buffer and keeps its cap: a kept worker's stderr, between
// its statements.
func (c *cappedBuffer) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = bytes.Buffer{}
	c.overflowed = false
}

// take hands over what was collected and leaves the buffer as it was before
// arm: empty, with no cap, so anything written to it before the next arm is
// an overflow. For a worker that stays, between its statements.
func (c *cappedBuffer) take() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.buf.Bytes()
	c.buf = bytes.Buffer{}
	c.max, c.onOverflow, c.firstLine, c.lineEnds = 0, nil, nil, nil
	c.scanned, c.lineSent = 0, false
	return b
}

// text is what was collected so far, for an error report.
func (c *cappedBuffer) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.overflowed {
		if c.drop {
			return len(p), nil
		}
		return 0, ErrResultTooLarge
	}
	if int64(c.buf.Len())+int64(len(p)) > c.max {
		c.overflowed = true
		if c.drop {
			room := c.max - int64(c.buf.Len())
			c.buf.Write(p[:room])
			return len(p), nil
		}
		if c.onOverflow != nil {
			c.onOverflow()
		}
		return 0, ErrResultTooLarge
	}
	n, err := c.buf.Write(p)
	if c.lineEnds != nil {
		for range bytes.Count(p, []byte{'\n'}) {
			select {
			case c.lineEnds <- struct{}{}:
			default:
			}
		}
	}
	if c.firstLine != nil && !c.lineSent {
		b := c.buf.Bytes()
		if i := bytes.IndexByte(b[c.scanned:], '\n'); i >= 0 {
			c.lineSent = true
			c.firstLine <- bytes.Clone(b[:c.scanned+i])
		} else {
			c.scanned = len(b)
		}
	}
	return n, err
}

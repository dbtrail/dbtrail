package shim

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Free SQL on the copy, over the MySQL protocol.
//
// Before this, a connection to the shim answered ONLY the four time-travel
// shapes (AS OF on a table or a row, _diff between two instants) and every
// other statement got ER_NOT_SUPPORTED_YET (1235). With a FreeSQL bound,
// an ordinary statement that is not time travel is handed to it instead:
// the embedded port binds the console's own SQL-on-the-copy executor (the
// one behind POST /api/sql), so an analyst with nothing but a mysql client
// runs joins and aggregations over the Parquet copy — same locked DuckDB
// child process, same views, same caps.
//
// What the client gets is DuckDB SQL over a MySQL wire: the SQL dialect is
// DuckDB's (the one the console's SQL card takes), not MySQL's. The wire
// does three MySQL-shaped things on top: USE selects the schema unqualified
// names resolve in (sqlsandbox.Job.Schema), SHOW DATABASES / SHOW COLUMNS
// are rewritten to their DuckDB equivalents (rewriteForDuckDB), and a
// result with more rows than the row cap is an error (1104, rowCapError)
// unless the connection asked for the cut with SET sql_select_limit. The
// standalone `bintrail shim` binds nothing and keeps refusing as before.
//
// The order in HandleQuery is load-bearing: time travel first (a parse
// error on a virtual schema stays 1064), then handshake noise (so a
// client's `select @@version_comment limit 1` never reaches DuckDB, which
// would fail it), then free SQL.

// FreeSQL runs one ordinary read-only statement on the server's Parquet
// copy. schema is where unqualified names resolve, "" for the default. The
// error must be one the client can be shown: the executor replaces a
// worker failure, whose text can carry host paths, before it gets here
// (freeSQLError does so again, as a belt).
type FreeSQL interface {
	// sess is what the connection set for itself (#2035): the statement
	// runs under that time zone and select limit, or fails; it never runs
	// under other ones.
	Run(ctx context.Context, statement, schema string, sess sqlsandbox.Session) (sqlsandbox.Result, error)
	// CopyUpdatedAt is the time of the snapshot the copy's tables answer
	// from; zero when there is none or it cannot be read. The router
	// compares it with the server's maximum copy age before it sends a
	// statement to the copy.
	CopyUpdatedAt(ctx context.Context) time.Time
	// RowCap is the most rows the copy returns for one statement on this
	// server: a result with more is refused, not cut. 0 when the copy names
	// no cap. The router holds a plan's estimate of the result against it
	// (#2115).
	RowCap() int
}

// Router is the read-routing seam (#2038): with one bound, an ordinary
// statement is no longer run on the copy by default. Everything that is not
// a SELECT, everything inside a transaction, every vetoed construct and every
// statement whose plan is cheap is FORWARDED to
// MySQL and answered with MySQL's own result; only a SELECT whose plan is
// expensive runs on the copy, and when the copy refuses it MySQL runs it
// instead. The implementation (internal/readrouter) holds one upstream
// MySQL connection per client connection, so transactions and USE behave as
// on MySQL itself, and once that connection is lost it says so on every
// statement (readrouter.CodeUpstreamLost) rather than reconnect behind the
// client's back.
type Router interface {
	// Decide says whether the copy should take the statement (EXPLAIN on
	// the source, except for the one shape decided on its text). An error
	// means "could not decide": the statement is forwarded.
	Decide(ctx context.Context, statement string) (readrouter.Decision, error)
	// Forward runs the statement on the source. A resultset is streamed
	// through sink and the returned Result is its tail (go-mysql writes the
	// trailing EOF from it); an OK packet comes back whole.
	Forward(ctx context.Context, statement string, sink readrouter.RowSink) (*mysql.Result, error)
	// Prepare prepares the statement on the source, which then binds its
	// arguments itself on every execution.
	Prepare(ctx context.Context, statement string) (readrouter.Stmt, error)
	// ColumnNames is how the source names the columns of the statement's
	// result, asked without running it. The copy's answer is sent under
	// these names.
	ColumnNames(ctx context.Context, statement string) ([]string, error)
	// UseDB selects the database on the upstream connection.
	UseDB(ctx context.Context, db string) error
	// InTransaction reports whether the upstream connection is inside an
	// explicit transaction (from MySQL's status flags).
	InTransaction() bool
	// Status is the state of the session on the source in MySQL's status
	// flags, as the source last reported it; known is false while there is
	// no session (the connection not opened yet, or lost). It is what the
	// port tells the client about its session, whoever answered the
	// statement (see SessionStatus).
	Status() (status uint16, known bool)
	// Ping asks the source whether the session this connection holds is
	// still there, which also refreshes what Status reports. It never opens
	// a connection: with none opened yet it returns nil and sends nothing.
	Ping(ctx context.Context) error
	// Lost is the error every command gets once a session this connection
	// had on the source is gone (readrouter.CodeUpstreamLost), nil while it
	// is not, and nil for a source that never let the connection in.
	Lost() error
	// Close drops the upstream connection.
	Close()
}

// RouterConfig is the per-server routing policy the handler applies before
// asking the Router.
type RouterConfig struct {
	// MaxCopyAge is how old the copy's snapshot may be for a statement to
	// run there. Zero means never: every statement is forwarded. Past it the
	// copy is asked for an answer only over tables unchanged since their
	// snapshot, and MaxCopyAge is then how long ago capture must be known to
	// have been complete (#2085).
	MaxCopyAge time.Duration
	// AnyCopyAge routes to the copy whatever the age of its snapshot
	// (#2084): the copy is treated as an asynchronous replica, whose lag is
	// a number to watch and not a rule. MaxCopyAge is then not read, zero
	// included, the copy's snapshot time is not asked for, and the copy is
	// never asked to vouch that tables are unchanged.
	AnyCopyAge bool
	// BusyRefuses answers MySQL error 1040 (ER_CON_COUNT_ERROR, "too many
	// connections") when the copy has no slot for an expensive statement,
	// whether the line for one was full or the statement waited the whole
	// wait (#2084). Unset, such a statement is forwarded to MySQL (#2112).
	// 1040 is what a full MySQL answers, and drivers and pools retry it.
	BusyRefuses bool
	// Status, when set, answers SHOW ROUTER STATUS on this connection
	// (#2084): name and value pairs, in the order to show them. The
	// statement is the port's own and is never sent to the source. Unset,
	// it is a statement like any other, which MySQL refuses.
	Status func(ctx context.Context) [][2]string
	// Observe, when set, is told every routing decision this connection
	// makes: route is "copy", "mysql" or "refused", reason one of the RouteReason*
	// constants (a closed vocabulary, so a caller can hang a metric label on
	// it). Called once per statement, whatever the statement then does on
	// the side it was sent to.
	Observe func(route RouteSide, reason RouteReason)
	// Answered, when set, is told each statement a side finished: who ran
	// it, how long that took, and whether the client got an error for it
	// (timedOut when the error was the statement's time running out). The
	// copy is reported only for a statement it answered: one it declines
	// goes to MySQL, and is MySQL's. Not reported, since nothing ran: a
	// refusal, and a statement that found the connection to the source
	// lost. So the answers add up to fewer than the decisions, also because
	// the port forwards a few statements outside the ladder (SHOW WARNINGS
	// after a forwarded statement, USE sent as text).
	//
	// The two sides' times are not the same measure. MySQL's includes
	// sending the rows to the client, which are streamed as they arrive;
	// the copy's ends when its answer is ready to send, and includes asking
	// the source for the column names where the port does that.
	//
	// stmt is the statement as the client sent it: for a prepared one, its
	// template, never the values it ran with (#2360), except one with the
	// copy hint (#3436), which runs as text with its arguments written in,
	// as on a connection the copy answers alone. It may carry literals, so
	// the caller keeps it to itself unless it blanks them.
	//
	// reason is why the statement went to that side: the RouteReason
	// Observe was told for the same statement, so a tally kept from either
	// hook reads the same.
	Answered func(side RouteSide, reason RouteReason, stmt string, took time.Duration, failed, timedOut bool)
	// ReadOnly refuses every statement that is not a read or the session and
	// transaction control around reads (readrouter.ReadOnlyRefusal), before
	// anything is asked of the Router: a refused statement never reaches the
	// source, not even as an EXPLAIN or a PREPARE (#2079).
	ReadOnly bool
	// LikeIgnoresCase is the server's switch that sends statements with
	// LIKE to the copy, written ILIKE there (readrouter.CopyOptions). Off,
	// LIKE keeps a statement on MySQL.
	LikeIgnoresCase bool
}

// RouteSide is who answered a routed statement; RouteReason why. Both are
// typed so a free-text detail (an error message, a host name) cannot be
// passed where a bounded metric label is expected.
type (
	RouteSide   string
	RouteReason string
)

// The routing decision vocabulary RouterConfig.Observe speaks. One constant
// per rung of routeStatement's ladder, plus SHOW WARNINGS and USE: a counter
// keyed on these answers "who answered, and why MySQL" without a label per
// statement.
const (
	RouteCopy  RouteSide = "copy"
	RouteMySQL RouteSide = "mysql"
	// RouteRefused: nobody ran the statement, the port refused it.
	RouteRefused RouteSide = "refused"

	RouteReasonNotASelect     RouteReason = "not_a_select"     // SHOW, BEGIN, COMMIT, a USE sent as a statement, …
	RouteReasonWrite          RouteReason = "write"            // INSERT/UPDATE/DELETE/DDL
	RouteReasonSessionSetting RouteReason = "session_setting"  // a SET statement
	RouteReasonInTransaction  RouteReason = "in_transaction"   // read-your-writes
	RouteReasonSessionDiffers RouteReason = "session_differs"  // the source's session holds a setting the copy does not reproduce
	RouteReasonRoutingOff     RouteReason = "routing_off"      // MaxCopyAge is zero
	RouteReasonVeto           RouteReason = "veto"             // a construct the copy answers differently
	RouteReasonExplainFailed  RouteReason = "explain_failed"   // EXPLAIN did not run (MySQL refused it)
	RouteReasonCheapPlan      RouteReason = "cheap_plan"       // below both thresholds
	RouteReasonBoundedLimit   RouteReason = "bounded_limit"    // a small LIMIT MySQL answers without reading past it
	RouteReasonCopyAgeUnknown RouteReason = "copy_age_unknown" // no snapshot time, or (#2777) how far behind the source the copy is cannot be told under the server's limit
	RouteReasonCopyTooOld     RouteReason = "copy_too_old"     // snapshot older than MaxCopyAge, and its tables not vouched for as unchanged (#2085)
	RouteReasonCopyRefused    RouteReason = "copy_refused"     // the copy errored or cut the result (a busy copy has its own two reasons below)
	RouteReasonShowWarnings   RouteReason = "show_warnings"    // SHOW WARNINGS after a MySQL statement
	RouteReasonUpstreamLost   RouteReason = "upstream_lost"    // nobody answered: the port's connection to the source is lost
	RouteReasonExpensivePlan  RouteReason = "expensive_plan"   // the copy answered, its snapshot within MaxCopyAge (past it: tables_unchanged)
	RouteReasonReadOnly       RouteReason = "read_only"        // refused: not a read, and the port is read-only
)

// RouteReasonPinned: a CREATE TEMPORARY TABLE, LOCK TABLES or PREPARE ran
// earlier on this connection, and nothing on it goes to the copy any more.
const RouteReasonPinned RouteReason = "connection_pinned"

// RouteReasonCopyColumnsDiffer: the copy declined a star or a NATURAL JOIN
// over a table whose columns there are not MySQL's (#2111), or a statement
// that names a column the copy does not hold (#2123), or one that uses a
// date, time or year column where the copy's type for it answers another
// way (#2133). A decision, not a fault, which is why it is not counted
// under RouteReasonCopyRefused.
const RouteReasonCopyColumnsDiffer RouteReason = "copy_columns_differ"

// RouteReasonCopySpatialValue: the copy met a geometry it does not answer as
// MySQL does (#3711: another SRID, a point on a side of a polygon, a number
// MySQL prints otherwise), or did for a statement of the same shape earlier on
// the connection. MySQL answered. Apart from veto, which costs the copy
// nothing, and from copy_refused, which counts faults.
const RouteReasonCopySpatialValue RouteReason = "copy_spatial_value"

// RouteReasonTablesUnchanged is the copy answering an expensive statement
// although its snapshot is older than MaxCopyAge, because every table the
// statement reads has had no change since its snapshot and capture is known
// to have been complete within MaxCopyAge (#2085). Apart from
// expensive_plan, so the two can be told apart in the tally.
const RouteReasonTablesUnchanged RouteReason = "tables_unchanged"

// RouteReasonHeavyOnCopy: the copy answered an expensive statement sent as
// text that a veto, or a refusal of the copy's, would have kept on MySQL
// for how the copy computes, sorts or prints a value (heavy.go). Its answer
// may differ from MySQL's. Apart from expensive_plan, so the tally shows how
// many answers may.
const RouteReasonHeavyOnCopy RouteReason = "heavy_on_copy"

// RouteReasonCopyBehindSource: the server has a limit on how far behind the
// source the copy may answer (#2777), and the data the statement would read
// on the copy was further behind than that: MySQL answered. Its own reason,
// apart from copy_too_old, which was the maximum copy age of the snapshot and
// the tables-unchanged rule that went with it.
const RouteReasonCopyBehindSource RouteReason = "copy_behind_source"

// RouteReasonResultOverCap: the plan is expensive, and says the statement
// returns more rows than the copy's row cap. MySQL answered and the copy was
// not tried: it would have run the statement, refused the result for its
// size (copy_refused), and MySQL would have run it again (#2115).
const RouteReasonResultOverCap RouteReason = "result_over_row_cap"

// RouteReasonCopyQueueFull and RouteReasonCopyWaitTimeout are the two ways a
// busy copy sends an expensive statement to MySQL (#2112). A statement that
// finds every slot of the copy taken WAITS for one (sqlsandbox.Runner.
// Reserve): it is MySQL's only when the line was already full as it arrived
// (copy_queue_full: as many statements waiting as the process lets wait,
// sqlsandbox.DefaultMaxWaiters inside watch and thousands on the router, and
// it did not wait at all), or when it waited the whole wait its process sets
// and no slot came free (copy_wait_timeout: sqlsandbox.DefaultMaxWait inside
// watch; on the router only under --max-wait, since a statement there waits
// with no time bound by default). Neither is a fault of the copy,
// which is why they are not counted under RouteReasonCopyRefused: a copy that
// is merely asked for more than it serves must not read as a broken one.
const (
	RouteReasonCopyQueueFull   RouteReason = "copy_queue_full"
	RouteReasonCopyWaitTimeout RouteReason = "copy_wait_timeout"
)

// RouteReasonCopyResultsHeld: the copy works and its slots may be free, but
// the port already holds as many results as it keeps in memory while it
// sends them (ResultBudget, #2241). Its own reason: what clears it is
// clients reading their answers, not more slots.
const RouteReasonCopyResultsHeld RouteReason = "copy_results_held"

// RouteReasonCancelled: the statement was on its way to the copy, waiting
// its turn or running there, and it ended before the copy answered: its
// client left, the port is stopping, or the connection's own time cap ran
// out. Counted under RouteRefused: nobody answered it, and it is NOT handed
// to MySQL. There is no one to read the answer, and the context a forward
// would be given has ended, which would start the statement on the source
// and then close the session it runs in.
const RouteReasonCancelled RouteReason = "cancelled"

// RouteReasonCopyHint: the statement asked for the copy with its hint,
// /*+ DBTRAIL_COPY */ (copyhint.go, #3436). Under copy when the copy answered
// it, under refused when it did not; never under mysql, since MySQL never
// runs it. Apart from the router's own reasons, so the tally tells the
// client's choices from the router's.
const RouteReasonCopyHint RouteReason = "copy_hint"

// RouteReasonOtherServer: the statement names a table of another server of
// the installation (#3928), which only the copy reads. Answered as a
// statement with the copy hint is: by the copy, or refused; never handed to
// MySQL.
const RouteReasonOtherServer RouteReason = "other_server"

// RouteReasonDeletedRows: the statement reads the rows deleted from a table
// since a moment (#3935), which only the copy has. Answered as a statement
// with the copy hint is: by the copy, or refused; never handed to MySQL.
const RouteReasonDeletedRows RouteReason = "deleted_rows"

// answerNoter is the optional half of a FreeSQL that keeps what answered
// the connection's last statement (#2369).
type answerNoter interface {
	NoteRoute(side string)
}

// answerCounter is the optional half of a FreeSQL that counts the
// statements of a connection that does not route: how long the copy took,
// and whether the client got an error.
type answerCounter interface {
	NoteAnswered(took time.Duration, refused bool)
}

// noteAnswer tells the FreeSQL what answered this connection's statement,
// if it keeps that.
func (h *Handler) noteAnswer(side string) {
	// The copy answers alone here: no reason, nothing else could answer.
	h.recordAnswer(RouteSide(side), "")
	if n, ok := h.freeSQL.(answerNoter); ok {
		n.NoteRoute(side)
	}
}

// observeRoute reports one decision to the bound observer, if any.
func (h *Handler) observeRoute(route RouteSide, reason RouteReason) {
	h.recordAnswer(route, reason)
	if h.routerCfg.Observe != nil {
		h.routerCfg.Observe(route, reason)
	}
}

// routerStatusRE matches the port's own SHOW ROUTER STATUS.
var routerStatusRE = regexp.MustCompile(`(?i)^\s*SHOW\s+ROUTER\s+STATUS\s*;?\s*$`)

// BindStatus gives a connection that does NOT route an answer to SHOW ROUTER
// STATUS (#2341): on a port whose routing is off, or for a connection that
// asked for the copy alone, the statement would otherwise reach the copy
// and come back as a syntax error that says nothing of routing. A routed
// connection takes its answer from RouterConfig.Status.
func (h *Handler) BindStatus(status func(ctx context.Context) [][2]string) {
	h.mu.Lock()
	h.unroutedStatus = status
	h.mu.Unlock()
}

// routerStatus answers SHOW ROUTER STATUS when this connection was given a
// status, routed or not; handled is false otherwise, and the statement goes
// on as any other.
func (h *Handler) routerStatus(qstr string) (res *mysql.Result, handled bool, err error) {
	if !routerStatusRE.MatchString(qstr) {
		return nil, false, nil
	}
	status := h.routerCfg.Status
	if h.router == nil {
		h.mu.Lock()
		status = h.unroutedStatus
		h.mu.Unlock()
	}
	if status == nil {
		return nil, false, nil
	}
	ctx, cancel := h.queryContext()
	defer cancel()
	pairs := status(ctx)
	rows := make([][]any, len(pairs))
	for i, p := range pairs {
		rows[i] = []any{p[0], p[1]}
	}
	if len(rows) == 0 {
		// The column types are read off the first row, so there is one.
		rows = [][]any{{"status", "nothing to report"}}
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"Variable_name", "Value"}, rows)
	if err != nil {
		return nil, true, err
	}
	return mysql.NewResult(rs), true, nil
}

// RouterConfig is the routing policy this connection was bound with, and
// whether it was bound to a router at all.
func (h *Handler) RouterConfig() (cfg RouterConfig, routing bool) {
	return h.routerCfg, h.router != nil
}

// SetCopyOnlyReason says why this connection is answered from the copy alone
// although Engine Routing is on (#2686): its server has no account the port
// may forward with. A statement the copy cannot run then gets that reason
// instead of the copy's own refusal, which says nothing about forwarding.
// Empty, the default, changes nothing.
func (h *Handler) SetCopyOnlyReason(why string) {
	h.mu.Lock()
	h.copyOnlyWhy = why
	h.mu.Unlock()
}

// copyOnlyRefusal is the error for a statement that is not a read on a
// connection SetCopyOnlyReason marked: MySQL's "an option prevents the
// statement" (1290), naming why nothing forwards and how to change it. A
// read, and the session and transaction control around reads, pass on to
// the copy as before (readrouter.ReadOnlyRefusal's allowlist).
func (h *Handler) copyOnlyRefusal(qstr string) error {
	h.mu.Lock()
	why := h.copyOnlyWhy
	h.mu.Unlock()
	if why == "" {
		return nil
	}
	what := readrouter.ReadOnlyRefusal(qstr)
	if what == "" {
		return nil
	}
	return mysql.NewError(mysql.ER_OPTION_PREVENTS_STATEMENT,
		"this server's statements are answered from its copy alone, which cannot run this one ("+what+"): "+why+". Nothing was sent to your MySQL.")
}

// BindRouter turns this connection into a routing one. Call once after the
// handshake, with a FreeSQL already bound; r must be non-nil.
func (h *Handler) BindRouter(r Router, cfg RouterConfig) {
	h.router = r
	h.routerCfg = cfg
}

// copyOpts is what this connection's server lets the copy answer that MySQL
// would answer otherwise.
func (h *Handler) copyOpts() readrouter.CopyOptions {
	// MySQLClockKeywords: the port's copy session always has MySQL's NOW()
	// and CURDATE() (sessionvars, Session.MySQLClock), so the keywords that
	// mean them can be written as those calls (#2611). MySQLDateFunctions:
	// DATE_FORMAT and DATEDIFF as the copy's strftime and date_diff, the
	// rewrite the port without routing has (#2628); the console keeps on
	// MySQL a call whose date is not a date column or a clock call
	// (readrouter.DateFunctionVeto). MySQLDateSub: DATE_SUB and SUBDATE with
	// an INTERVAL as the copy's macro, defined under the same
	// Session.MySQLClock; the console keeps on MySQL a call the copy would
	// answer another way (readrouter.DateSubVeto). MySQLDateAdd: DATE_ADD,
	// ADDDATE and d + or - INTERVAL inside the copy's macros, which refuse a
	// result outside the years 1 to 9999, where MySQL answers NULL (#2800).
	// MySQLTimestampDiff: TIMESTAMPDIFF as the copy's macros, defined there
	// too; the console keeps on MySQL a call whose dates are not date columns
	// or clock calls (readrouter.TimestampDiffVeto). MySQLAvg: AVG as the
	// copy's exact average, defined there too (#2920, #3388); the
	// console keeps on MySQL an AVG of anything but a whole-number or DECIMAL
	// column, or one used other than as a column of the select list
	// (readrouter.AvgVeto).
	// MySQLLength: LENGTH and OCTET_LENGTH as the copy's strlen, a count of
	// bytes as MySQL's (#2918); the console keeps on MySQL a call whose
	// argument is not a text column in utf8mb4, utf8mb3 or ascii
	// (readrouter.LengthVeto). MySQLDivision: n / d as the copy's macros,
	// a DECIMAL as MySQL's, defined there too; a / the rewrite does not
	// write so is the veto list's, as before.
	return readrouter.CopyOptions{LikeIgnoresCase: h.routerCfg.LikeIgnoresCase, MySQLClockKeywords: true, MySQLDateFunctions: true, MySQLDateSub: true, MySQLDateAdd: true, MySQLTimestampDiff: true, MySQLAvg: true, MySQLLength: true, MySQLDivision: true}
}

// Close releases what a connection holds: the router's upstream connection,
// and its share of the port's result budget. Safe to call on a handler that
// bound nothing.
func (h *Handler) Close() {
	h.ReleaseResult()
	if sp := h.spooled; sp != nil {
		h.spooled = nil
		h.closeSpool(sp.spool)
	}
	if h.router != nil {
		h.router.Close()
	}
}

// errCopyTruncated: the copy answered, but cut the result at the port's row
// or cell cap. Under routing that is a refusal, not an answer: MySQL would
// have returned every row, and a client that does not read the warning
// count would take the cut result for the whole one.
var errCopyTruncated = errors.New("the copy's result exceeded the port's row or cell cap")

// routeOps is how one statement is run on each side of the routing ladder.
// A text statement and a prepared one differ only in these: the ladder
// itself (route) is one.
type routeOps struct {
	// forward runs the statement on the source and observes the decision.
	forward func(reason RouteReason, detail string) (*mysql.Result, error)
	// forwardAnew is forward with the whole time limit ahead of it, for a
	// statement the copy ran and handed back. Set for one sent as text.
	forwardAnew func(reason RouteReason, detail string) (*mysql.Result, error)
	// decide asks the source for the plan and applies the policy.
	decide func() (readrouter.Decision, error)
	// runCopy runs the statement on the copy; reason is the decision's.
	// unchangedWithin, when not zero, asks the copy to answer only if the
	// tables the statement reads are unchanged since their snapshot
	// (sqlsandbox.Session.UnchangedWithin, #2085).
	runCopy func(reason string, unchangedWithin time.Duration) (*mysql.Result, error)
	// extraVeto, when set, names one more reason to keep the statement on
	// MySQL (checked after the statement's own vetoes), or "".
	extraVeto func() string
	// toFile says runCopy can send a result past the memory cap from a
	// file (sqlsandbox.Session.ResultToFile): the copy then has no row cap,
	// so a plan's estimate is not held against one (resultOverRowCap).
	toFile bool
	// text says the statement was sent as text, not prepared: an expensive
	// one is answered by the copy even where it may answer otherwise than
	// MySQL (heavy.go).
	text bool
}

// readWriteRefused is why a read-only port refuses a statement that would
// make the session's transactions writable and that it cannot answer itself.
const readWriteRefused = "READ WRITE would make the session's transactions writable (send SET SESSION TRANSACTION READ WRITE, or a SET of transaction_read_only, alone and as a plain statement: the port answers those and stays read-only)"

// routeStatement is HandleQuery's path with a Router bound: the time-travel
// shapes were already served, so what arrives here is MySQL traffic.
func (h *Handler) routeStatement(currentDB, qstr string) (*mysql.Result, error) {
	if h.routerCfg.ReadOnly {
		// The session on the source is marked read-only, and stays so: a
		// statement that would take the mark back is answered here, as a
		// server with read_only=ON answers it (readrouter.ReadOnlyMark).
		switch action, send := readrouter.ReadOnlyMark(qstr); action {
		case readrouter.MarkAnswer:
			h.logger.Debug("Engine Routing: answered by the port, the session stays read-only on the source")
			return &mysql.Result{Status: h.SessionStatus()}, nil
		case readrouter.MarkRewrite:
			qstr = send
		case readrouter.MarkRefuse:
			return nil, h.refuseReadOnly(readWriteRefused)
		}
	}
	ctx, cancel := h.queryContext()
	defer cancel()
	// A text statement's answer can be streamed to the client, so a large
	// one comes from a file (#2575); a prepared one's is buffered.
	toFile := h.conn != nil && !h.buffered
	res, err := h.route(ctx, qstr, routeOps{
		toFile: toFile,
		// A prepared statement's EXECUTE written out as text
		// (HandleStmtExecute) is answered in the binary protocol: not text.
		text: !h.buffered,
		forward: func(reason RouteReason, detail string) (*mysql.Result, error) {
			return h.forward(ctx, qstr, reason, detail)
		},
		forwardAnew: func(reason RouteReason, detail string) (*mysql.Result, error) {
			// Of the connection's context, as ctx: a client that leaves
			// still ends it.
			anew, done := h.queryContext()
			defer done()
			return h.forward(anew, qstr, reason, detail)
		},
		decide: func() (readrouter.Decision, error) { return h.router.Decide(ctx, qstr) },
		runCopy: func(reason string, unchangedWithin time.Duration) (*mysql.Result, error) {
			o := h.copyOpts()
			o.MySQLSpatial, o.MySQLDistance4326 = h.heavy.spatial, h.heavy.distance4326
			text, err := copyText(qstr, o)
			if err != nil {
				return nil, err
			}
			res, err := h.runFreeSQLRouted(currentDB, text, readrouter.ShapeOf(qstr), readrouter.KeepsJoinOrder(qstr), readrouter.HasStraightJoin(qstr), toFile, false, reason, unchangedWithin)
			if err != nil && h.heavy.on && strings.Contains(err.Error(), sqlsandbox.DivisionRefusalApprox) {
				// A side of a division the copy was sent as its macro is
				// not a whole number or a DECIMAL (a DOUBLE): MySQL divides
				// it as a DOUBLE, and so does the copy's own /. An expensive
				// statement is answered by the copy as it was before the
				// division was written as the macro (heavy.go): its own /,
				// counted as let past the division's veto.
				o.MySQLDivision = false
				if readrouter.HardVetoOpts(qstr, o) == "" {
					if again, aerr := copyText(qstr, o); aerr == nil {
						if h.heavy.relaxed == "" {
							h.heavy.relaxed = readrouter.VetoOpts(qstr, o)
						}
						res, err = h.runFreeSQLRouted(currentDB, again, readrouter.ShapeOf(qstr), readrouter.KeepsJoinOrder(qstr), readrouter.HasStraightJoin(qstr), toFile, false, reason, unchangedWithin)
					} else {
						h.logger.Debug("Engine Routing: an expensive statement could not be written for the copy with its divisions as written; MySQL answers it", "err", aerr)
					}
				}
			}
			if err != nil {
				return nil, err
			}
			// Asked only once the copy has answered: a statement the copy
			// hands back costs the source nothing more. Under a deadline of
			// its own, not the statement's: that one began before the plan
			// was asked for and may be over by now, and a call on the source
			// under an expired deadline drops the connection to it, which is
			// the client's session there. An answer already in hand must not
			// cost that.
			namesCtx, done := h.queryContext()
			defer done()
			names, err := h.router.ColumnNames(namesCtx, qstr)
			h.nameAsSource(res, names, err)
			return res, nil
		},
	})
	// Here, not in runCopy: once a row is on the wire nothing may be
	// forwarded, and the ladder forwards whatever error the copy's side
	// returns. The source's names are on the header by now.
	return h.sendSpooled(res, err)
}

// closeSpool removes a result file, saying so when it cannot: a folder left
// behind holds disk the next large results are refused for want of.
func (h *Handler) closeSpool(sp *sqlsandbox.Spool) {
	if err := sp.Close(); err != nil {
		h.logger.Warn("free sql: could not remove a large result's file", "err", err)
	}
}

// spooledAnswer is a copy's answer whose rows are in a file: what turns
// each cell into the text the wire carries, as freeSQLResultset does.
type spooledAnswer struct {
	spool   *sqlsandbox.Spool
	columns []sqlsandbox.Column
	loc     *time.Location
	// digits are the fractional seconds each date and time column is
	// printed with (answerDateDigits, #2849).
	digits []int
	// binary is a prepared statement's answer: its rows go out in the
	// binary encoding, under the header's types.
	binary bool
}

// sendSpooled sends the rows of the copy's answer waiting in a file, if
// there is one, behind the header res carries, and returns what closes the
// resultset. Without one, res and err are the statement's answer as they
// are. The file goes once it is read or the read stops. A failure after the
// header is out reaches the client as an error in the middle of the
// resultset, as one from MySQL does: never forwarded, which would write a
// second answer on the same connection.
//
// The statement's deadline does not run here: it began before the plan was
// asked for, and the copy has answered. As for a result in memory, what
// bounds the send is the connection's own write deadline, which a client
// that stops reading reaches.
func (h *Handler) sendSpooled(res *mysql.Result, err error) (*mysql.Result, error) {
	sp := h.spooled
	if sp == nil {
		return res, err
	}
	h.spooled = nil
	defer h.closeSpool(sp.spool)
	if err != nil || res == nil || res.Resultset == nil {
		// Only a bug gets here: the copy's answer is res itself.
		if err == nil {
			err = errors.New("the copy's answer was lost before it was sent")
		}
		return nil, err
	}
	if sp.binary {
		// In memory a column whose cells do not all encode under its type
		// is declared text (binaryResultset), which takes every row: the
		// file is read once for that before the header goes out.
		if err := sp.binaryTypes(res.Resultset.Fields); err != nil {
			h.logger.Warn("free sql: a large result's file could not be read; the client got an error", "err", err)
			return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("the result could not be read: %v", err))
		}
	}
	w := newStreamWriterFields(h.out(), res.Resultset.Fields)
	w.status = h.SessionStatus()
	w.binary = sp.binary
	row := make([]any, len(sp.columns))
	sent := 0
	var wireErr error
	err = sp.spool.Each(func(cells []any) error {
		if len(cells) != len(sp.columns) {
			return fmt.Errorf("row %d of the result file has %d cells for %d columns", sent+1, len(cells), len(sp.columns))
		}
		for j, c := range cells {
			cell, err := freeSQLCellDigits(c, sp.columns[j].Type, sp.loc, sp.binary, digitsAt(sp.digits, j))
			if err != nil {
				return cellError(err, sp.columns, j, sent)
			}
			row[j] = cell
		}
		if wireErr = w.writeRow(row); wireErr != nil {
			return wireErr
		}
		sent++
		return nil
	})
	if err != nil {
		if wireErr != nil {
			// The client stopped reading or left: its own doing, and the
			// connection is likely gone with it.
			h.logger.Debug("free sql: the client stopped taking a large result", "rows_sent", sent, "rows", sp.spool.Rows(), "err", err)
		} else {
			h.logger.Warn("free sql: a large result's file could not be read to the end; the client got an error after the rows sent",
				"rows_sent", sent, "rows", sp.spool.Rows(), "err", err)
		}
		return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR,
			fmt.Sprintf("the result stopped after %d of its %d rows: %v", sent, sp.spool.Rows(), err))
	}
	return w.finish()
}

// nameAsSource puts the source's column names on what the copy answered, so
// that a client reads the same names whoever answered. The copy names an
// expression with no alias its own way (count_star() where MySQL says
// COUNT(*)) and a column as it was declared, where MySQL repeats the
// statement's spelling. names and err are what the source said of the
// statement's columns. When it could not say, or counts other columns than
// the copy returned, the copy's names stay and the log says so once per
// connection: the cells are right either way.
func (h *Handler) nameAsSource(res *mysql.Result, names []string, err error) {
	if res == nil || res.Resultset == nil {
		return
	}
	rs := res.Resultset
	switch {
	case err != nil:
		h.routeWarn("names", "Engine Routing: the source could not say how it names a statement's columns, so the copy's answer keeps the copy's names for them (an expression with no alias is then named differently from MySQL's answer)", err)
		return
	case len(names) != len(rs.Fields):
		h.routeWarn("names-count", "Engine Routing: the source and the copy count different columns for a statement, so the copy's answer keeps the copy's names", fmt.Errorf("the source names %d columns, the copy returned %d", len(names), len(rs.Fields)))
		return
	}
	// The index by name is kept only where the result has one (the port's
	// own results do not): rebuilt, so no column is found under a name it
	// no longer has. The first of two columns of one name wins.
	indexed := len(rs.FieldNames) > 0
	if indexed {
		rs.FieldNames = make(map[string]int, len(names))
	}
	for i, name := range names {
		rs.Fields[i].Name = []byte(name)
		if indexed {
			if _, taken := rs.FieldNames[name]; !taken {
				rs.FieldNames[name] = i
			}
		}
	}
}

// maxErrMsg is the most of an error message the mysql client shows: its
// MYSQL_ERRMSG_SIZE is 512 bytes, the last one a NUL.
const maxErrMsg = 511

// copyDialectCodes are the source's errors for SQL it does not read, as a
// statement in the copy's SQL gets them on MySQL 8.0, 8.4 and 9.x and on
// MariaDB: a syntax error (1064, the copy's :: cast), a function that does
// not exist (1305; 1630 where a space follows the name), a typed literal it
// does not take (1525, TIMESTAMP '1970-01-01' with no time), and a stored
// function's wrong arguments (1584). Only these get copyDialectHint.
var copyDialectCodes = map[uint16]bool{
	mysql.ER_PARSE_ERROR:       true, // 1064
	mysql.ER_SP_DOES_NOT_EXIST: true, // 1305
	1525:                       true, // ER_WRONG_VALUE
	1584:                       true, // ER_WRONG_PARAMETERS_TO_STORED_FCT
	1630:                       true, // ER_FUNC_INEXISTENT_NAME_COLLISION
}

// copyDialectHint is what a SELECT forwarded to the source gets back when it
// was written in the copy's SQL (#3377). On a routed connection such a
// statement goes to MySQL (the source cannot plan it, so the router cannot
// send it to the copy), which refuses it, and often for something else
// than the copy's function: tplytics' DuckDB text of a sales trend failed
// with 1525 "Incorrect DATETIME value: '1970-01-01'", MySQL refusing the
// copy's TIMESTAMP '1970-01-01' before it reached time_bucket. MySQL's error
// stays its own, same code and state, and its message gets a sentence more:
// what in the statement is the copy's SQL, and the connection that takes it.
//
// Only an error MySQL itself returned for SQL it does not read
// (copyDialectCodes) gets it, and only for a statement that calls a function
// of the copy's SQL (readrouter.CopyDialectCall): an answer passes as it is
// (a function of the client's own of that name), and so does a statement
// written for MySQL, whatever it failed with. The code and the state stay
// MySQL's, so a client that reads them reads the same.
func (h *Handler) copyDialectHint(qstr string) func(*mysql.Result, error) (*mysql.Result, error) {
	return func(res *mysql.Result, err error) (*mysql.Result, error) {
		// Only an error that says the source does not read the statement's
		// SQL (copyDialectCodes). A privilege refused, a table that does not
		// exist, a statement stopped while it ran (a function of the
		// client's own under that name) or a lost connection is said as it
		// is: a privilege refused must not be answered with the way to the
		// copy.
		var me *mysql.MyError
		if err == nil || !errors.As(err, &me) || !copyDialectCodes[me.Code] {
			return res, err
		}
		call := readrouter.CopyDialectCall(qstr)
		if call == "" {
			return res, err
		}
		// The console's port binds "server:" and the server the connection
		// opened (its id when an application login opened it, which has no
		// @copy of its own).
		server := "<server>"
		if s, ok := strings.CutPrefix(h.actor, "server:"); ok && s != "" {
			server = s
		}
		what := call
		if call == "::" {
			what = "a :: cast"
		}
		hint := " (DBTrail: " + what + " is DuckDB SQL, for the copy. This connection is routed, so the statement went to the source." +
			" To use the copy, connect as " + server + "@copy with the port's password)"
		// The mysql client shows at most 511 bytes of a message
		// (MYSQL_ERRMSG_SIZE): MySQL's text is cut first, so that the
		// connection to use is never what falls off.
		text := me.Message
		if room := maxErrMsg - len(hint); len(text) > room {
			text = strings.ToValidUTF8(text[:max(room-3, 0)], "") + "..."
		}
		msg := text + hint
		return res, &mysql.MyError{Code: me.Code, Message: msg, State: me.State}
	}
}

// clientProbe reports whether stmt, failed with err, is a statement a client
// sends on its own and expects to fail (#2565), so that the failure is not
// counted as one of the source's, nor as the copy's where it answers alone
// (#3608): the mysql client (8.1 and later) sends
// "select $$" on every connection to learn whether the server reads $$ as a
// dollar quote, and ignores the error (client/mysql.cc,
// server_supports_dollar_quote): 1064 where it does, 1054 (unknown column
// '$$') on MySQL 8.0. Matched byte for byte and by error code, so a person's
// own syntax error is never hidden: the client sends exactly these 9 bytes.
// One exception, kept on purpose: where the copy answers alone, the copy hint
// is taken out before this is asked, so `select /*+ DBTRAIL_COPY */ $$` is
// counted as the probe. Its error still reaches the client.
func clientProbe(stmt string, err error) bool {
	var me *mysql.MyError
	return stmt == "select $$" && errors.As(err, &me) &&
		(me.Code == mysql.ER_PARSE_ERROR || me.Code == mysql.ER_BAD_FIELD_ERROR)
}

// route is the routing ladder, one rung per reason a statement is MySQL's;
// only an expensive SELECT on a fresh copy reaches the last one.
func (h *Handler) route(ctx context.Context, qstr string, ops routeOps) (*mysql.Result, error) {
	if err := h.readOnlyRefusal(qstr); err != nil {
		return nil, err
	}
	if answered := h.routerCfg.Answered; answered != nil {
		forward, runCopy := ops.forward, ops.runCopy
		ops.forward = func(reason RouteReason, detail string) (*mysql.Result, error) {
			start := time.Now()
			res, err := forward(reason, detail)
			took := time.Since(start)
			switch {
			case err == nil:
				answered(RouteMySQL, reason, qstr, took, false, false)
			case !readrouter.IsLost(err):
				// MySQL's own error: it ran the statement and said no. A
				// 1317 with the statement's time run out is the forwarder
				// having stopped it on the source at the deadline
				// (readrouter.Forwarder.watchStatement): a timeout, answered
				// by MySQL with the connection kept.
				var me *mysql.MyError
				timedOut := errors.As(err, &me) && me.Code == mysql.ER_QUERY_INTERRUPTED &&
					errors.Is(ctx.Err(), context.DeadlineExceeded)
				// A client's own probe, whose error the client expects and
				// ignores, is an answer and not a failure (#2565).
				answered(RouteMySQL, reason, qstr, took, !clientProbe(qstr, err), timedOut)
			case errors.Is(ctx.Err(), context.DeadlineExceeded):
				// The statement's time ran out and it could not be stopped
				// on the source, so the forwarder closed the socket: it
				// reaches here as a lost connection, and it is the
				// statement's own context that says which. The forward
				// observes a lost connection as upstream_lost, and the
				// answer says the same.
				answered(RouteMySQL, RouteReasonUpstreamLost, qstr, took, true, true)
			}
			// Any other lost connection is nobody's answer: the source was
			// not reached, or the client left. The decision says so
			// (upstream_lost), and a failure in microseconds counted here
			// would read as MySQL being fast and wrong.
			return res, err
		}
		ops.runCopy = func(reason string, unchangedWithin time.Duration) (*mysql.Result, error) {
			start := time.Now()
			res, err := runCopy(reason, unchangedWithin)
			if err == nil {
				// The reason route observes for the copy's answer, below.
				answered(RouteCopy, h.copyReason(unchangedWithin), qstr, time.Since(start), false, false)
			}
			return res, err
		}
	}
	// Whatever is forwarded and is not positively a plain read may change
	// the source's session: the port stops assuming it knows it
	// (routedsession.go). Marked after the statement ran, whatever it
	// answered: a failed CALL may have set half of what it meant to.
	if !readrouter.PlainRead(qstr) {
		forward := ops.forward
		ops.forward = func(reason RouteReason, detail string) (*mysql.Result, error) {
			res, err := forward(reason, detail)
			h.markSessionUnknown()
			return res, err
		}
	}
	kind := readrouter.Classify(qstr)
	switch kind {
	case readrouter.KindSet:
		// A SET is MySQL's and nothing more: what it did to the session is
		// read back when a statement next heads for the copy. The other
		// statements of this kind (CREATE TEMPORARY TABLE, LOCK TABLES,
		// PREPARE, and anything opening with an executable comment) change
		// what later statements mean in ways no read-back shows: they keep
		// the connection on MySQL for good.
		if readrouter.LeadingKeyword(qstr) != "SET" {
			h.mu.Lock()
			h.routePinned = true
			h.mu.Unlock()
		}
		return ops.forward(RouteReasonSessionSetting, "session setting")
	case readrouter.KindWrite:
		// A write reaches the source with the registry's account, on the
		// strength of the console token. Named in the log at info: the
		// audit trail covers historical reads, and this is neither.
		h.logger.Info("Engine Routing: write forwarded to mysql", "statement", readrouter.LeadingKeyword(qstr))
		return ops.forward(RouteReasonWrite, "write")
	case readrouter.KindTxnBegin, readrouter.KindTxnEnd, readrouter.KindOther:
		return ops.forward(RouteReasonNotASelect, "not a select")
	}
	// A SELECT from here on. One written in the copy's SQL can only fail on
	// MySQL, whichever rung forwards it: its error says so (#3377).
	forwardSelect := ops.forward
	ops.forward = func(reason RouteReason, detail string) (*mysql.Result, error) {
		return h.copyDialectHint(qstr)(forwardSelect(reason, detail))
	}
	h.mu.Lock()
	pinned := h.routePinned
	h.mu.Unlock()
	switch {
	case h.router.InTransaction():
		return ops.forward(RouteReasonInTransaction, "in transaction")
	case pinned:
		return ops.forward(RouteReasonPinned, "a temporary table, a table lock or a PREPARE earlier on this connection")
	case h.routerCfg.MaxCopyAge <= 0 && !h.routerCfg.AnyCopyAge:
		return ops.forward(RouteReasonRoutingOff, "routing to the copy is off (no max copy age)")
	}
	// A veto that is only how the copy computes a value does not keep an
	// expensive statement sent as text off the copy (heavy.go): its plan is
	// asked for, and a cheap one is MySQL's under the veto, as before.
	h.heavy = heavyState{}
	defer func() { h.heavy = heavyState{} }()
	// The spatial calls the copy answers as MySQL 8 does (#3711), for a
	// statement sent as text. The port may not know yet what the source is:
	// asked again below, once there is a connection to it.
	opts := h.copyOpts()
	if mysql8, known := h.spatialSource(); ops.text && (mysql8 || !known) {
		opts.MySQLSpatial, opts.MySQLDistance4326 = true, true
	}
	if v := readrouter.VetoOpts(qstr, opts); v != "" {
		if !ops.text || readrouter.HardVetoOpts(qstr, opts) != "" {
			return ops.forward(RouteReasonVeto, "veto: "+v)
		}
		h.heavy.relaxed = v
	}
	if ops.extraVeto != nil {
		if v := ops.extraVeto(); v != "" {
			return ops.forward(RouteReasonVeto, "veto: "+v)
		}
	}
	// The plan first, the copy's freshness second: freshness costs a
	// snapshot listing (an S3 call on an S3 copy), and the cheap reads
	// this exists to keep fast must not pay it.
	d, err := ops.decide()
	if err != nil {
		if h.heavy.relaxed != "" {
			// Vetoed, as it was before its plan was asked for; said, or a plan
			// that always fails would keep the copy from every such statement
			// with nothing to show for it.
			h.routeWarn("explain-heavy", "Engine Routing: could not explain a vetoed statement the copy could have taken for its cost, forwarded under its veto", err)
			return ops.forward(RouteReasonVeto, "veto: "+h.heavy.relaxed+"; could not explain: "+err.Error())
		}
		h.routeWarn("explain", "Engine Routing: could not explain, statement forwarded", err)
		return ops.forward(RouteReasonExplainFailed, "could not explain: "+err.Error())
	}
	if !d.ToCopy && h.heavy.relaxed != "" {
		// Cheap: the veto stands, under its own reason.
		return ops.forward(RouteReasonVeto, "veto: "+h.heavy.relaxed+"; "+d.Reason)
	}
	if !d.ToCopy {
		reason := RouteReasonCheapPlan
		if d.Rule == readrouter.RuleBoundedLimit {
			reason = RouteReasonBoundedLimit
		}
		return ops.forward(reason, d.Reason)
	}
	if why := h.resultOverRowCap(ctx, d, qstr); why != "" && !(ops.toFile && h.resultFileRoom()) {
		return ops.forward(RouteReasonResultOverCap, why+"; "+d.Reason)
	}
	var unchangedWithin time.Duration
	tooOld := ""
	if !h.routerCfg.AnyCopyAge {
		at := h.freeSQL.CopyUpdatedAt(ctx)
		if at.IsZero() {
			h.routeWarn("age", "Engine Routing: copy age unknown, expensive statement forwarded", nil)
			return ops.forward(RouteReasonCopyAgeUnknown, "copy age unknown")
		}
		unchangedWithin, tooOld = h.pastMaxCopyAge(at)
	}
	// Last, the source's session: the copy answers only under one it
	// reproduces. Asked here and not earlier, so only a statement that
	// would otherwise go to the copy pays the read-back.
	if why := h.sessionKeepsCopyFromAnswering(ctx, qstr); why != "" {
		return ops.forward(RouteReasonSessionDiffers, "session differs: "+why)
	}
	// Under a utf8mb3 connection, a statement with a character utf8mb3 does
	// not have (#2917). Here and not with the other vetoes: what the
	// connection's character set is is only known once the session is read.
	if v := h.narrowStatementVeto(qstr); v != "" {
		return ops.forward(RouteReasonVeto, "veto: "+v)
	}
	// A statement whose answer from the copy could not go out under
	// utf8mb3 results earlier on this session goes to MySQL straight away.
	narrowFP := ""
	if narrowResults, _ := h.narrowSession(); narrowResults {
		narrowFP = readrouter.Fingerprint(qstr)
		if h.narrowRemembered(narrowFP) {
			return ops.forward(RouteReasonSessionDiffers, "session differs: character_set_results = utf8mb3: "+
				"an earlier answer of the copy to this statement on this connection held a character utf8mb3 does not have")
		}
	}
	// A statement that reads the copy's clock (#2611) also needs the source's
	// clock to be the time: asked of every such statement.
	if readrouter.CallsNow(qstr) {
		if why := h.clockKeepsCopyFromAnswering(ctx); why != "" {
			return ops.forward(RouteReasonSessionDiffers, "session differs: "+why)
		}
	}
	spatialFP := ""
	if opts.MySQLSpatial {
		text, spatial, why := spatialCopyText(qstr, opts)
		if why != "" {
			return ops.forward(RouteReasonVeto, "veto: "+why)
		}
		if spatial {
			if mysql8, _ := h.spatialSource(); !mysql8 {
				return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoSpatialSource)
			}
			spatialFP = readrouter.Fingerprint(qstr)
			if h.spatialRemembered(spatialFP) {
				return ops.forward(RouteReasonCopySpatialValue, "the copy refused a spatial value of a statement of this shape earlier on this connection")
			}
			if why := h.spatialSourceAsked(ctx); why != "" {
				return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoSpatialSource+": "+why)
			}
			if readrouter.NeedsSameMath(text) {
				if why := h.spatialMathDiffers(ctx); why != "" {
					return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoSpatialMath+": "+why)
				}
			}
			if readrouter.MayMeet4326(text) {
				// The text does not say the SRID of its columns. When the
				// source is another, the copy still answers over SRID 0, as
				// it did before it took 4326, and refuses the rest.
				if why, answered := h.ellipsoidMathDiffers(ctx); why != "" {
					opts.MySQLDistance4326 = false
					if _, _, held := spatialCopyText(qstr, opts); held != "" {
						// A point in SRID 4326 is written in it.
						return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoSpatialEllipsoid+": "+why)
					}
					if !answered {
						// The next one asks again (ellipsoidAsks), so a
						// value in 4326 this one meets is not to keep its
						// shape off the copy.
						spatialFP = ""
					}
				}
			}
			if readrouter.NeedsSpatialExtension(text) {
				if why := h.spatialUnready(); why != "" {
					h.routeWarn("spatial", "Engine Routing: a statement with ST_Contains, ST_Within or ST_Intersects was forwarded to mysql because the copy cannot use DuckDB's spatial extension: "+why, nil)
					return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoSpatialExtension)
				}
			}
			h.heavy.spatial, h.heavy.distance4326 = true, opts.MySQLDistance4326
		}
	}
	// And the transaction once more (#2607). The port opens its connection to
	// the source on demand, so the session's first statement was asked above
	// with no answer from the source yet. A source whose sessions open with
	// autocommit off (its configuration, an init_connect) says so first in
	// the answer to the EXPLAIN that connection ran.
	if h.router.InTransaction() {
		return ops.forward(RouteReasonInTransaction, "in transaction")
	}
	// Under a session time zone other than UTC, a statement is decided as
	// before (heavy.go): the veto stands, and the copy is held to every
	// refusal.
	h.heavy.on = ops.text && h.sessionInUTC() && !h.heavy.spatial
	if h.heavy.relaxed != "" && !h.heavy.on {
		return ops.forward(RouteReasonVeto, "veto: "+h.heavy.relaxed+"; the session's time zone is not UTC")
	}
	res, err := ops.runCopy(d.Reason, unchangedWithin)
	var changed *sqlsandbox.MayHaveChangedError
	if errors.As(err, &changed) {
		// Not a fault and not a warning: the rule the port had before it
		// asked, under the reason it always had.
		return ops.forward(RouteReasonCopyTooOld, tooOld+"; "+changed.Reason)
	}
	var behind *sqlsandbox.BehindSourceError
	if errors.As(err, &behind) {
		// The server's limit on how far behind the source the copy may answer
		// (#2777): not a fault and not a warning, the rule the operator set.
		// An age that cannot be told under a limit is MySQL's too, under the
		// reason that always meant it.
		if behind.Unknown {
			return ops.forward(RouteReasonCopyAgeUnknown, behind.Reason)
		}
		return ops.forward(RouteReasonCopyBehindSource, behind.Reason)
	}
	var differ *sqlsandbox.ColumnsDifferError
	if errors.As(err, &differ) {
		// The copy works; it declined this statement because its answer would
		// not have MySQL's columns (#2111), one of its names could mean
		// something else there (#2123), or a date, time or year column
		// would be read another way (#2133). Its own reason and its own
		// warning, so it does not read as a fault nor use up a fault's.
		h.routeWarn("columns", "Engine Routing: the copy's columns are not MySQL's for a statement (a star, a NATURAL JOIN, the name of a column the copy does not hold, or a date, time or year column it reads another way), forwarded to mysql", err)
		return ops.forward(RouteReasonCopyColumnsDiffer, "copy's columns differ: "+differ.Reason)
	}
	var narrowStmt *narrowStatementError
	if errors.As(err, &narrowStmt) {
		// The same veto, found in a prepared statement's arguments.
		return ops.forward(RouteReasonVeto, "veto: "+narrowStmt.why)
	}
	var narrow *narrowResultError
	if errors.As(err, &narrow) {
		// The copy answered with what utf8mb3 results cannot carry (#2917):
		// a setting of the session the copy does not reproduce for this
		// answer, so the statement is MySQL's under that reason.
		h.routeWarn("narrow-results", "Engine Routing: an answer of the copy held a character utf8mb3 does not have (four bytes in UTF-8, as an emoji) "+
			"while the connection's character_set_results is utf8mb3; such statements are run on MySQL, which sends the character as '?' "+
			"(a client that asks for utf8mb4 gets them from the copy)", nil)
		if narrowFP != "" {
			h.rememberNarrow(narrowFP)
		}
		return ops.forward(RouteReasonSessionDiffers, "session differs: "+narrow.Error())
	}
	var held *ResultsHeldError
	if errors.As(err, &held) {
		// The copy works; the port has no room for another result (#2241).
		h.routeWarn("results", "Engine Routing: the port is still sending as many results as it keeps in memory at once, an expensive statement forwarded to mysql", err)
		return ops.forward(RouteReasonCopyResultsHeld, "port holds its results: "+err.Error())
	}
	if errors.Is(err, sqlsandbox.ErrBusy) {
		// The copy works and was asked for more than it serves (#2112). The
		// statement either waited the whole time a statement waits, or found
		// the line full and did not wait: told apart, because the first has
		// already cost the client that wait and the second cost it nothing.
		// A cancelled wait (the client left) is neither, and has its own
		// rung below.
		reason, detail := RouteReasonCopyQueueFull, "copy busy, and the line for it full: "
		var waited *sqlsandbox.BusyError
		if errors.As(err, &waited) {
			reason, detail = RouteReasonCopyWaitTimeout, "copy busy for the whole wait: "
		}
		if h.routerCfg.BusyRefuses {
			// Not forwarded (#2084): a port sized to keep expensive reads
			// off the source does not hand them to it when they are many.
			// The client is told what a full server tells it.
			h.routeWarn("busy", "Engine Routing: the copy was busy (every slot taken, and the line for one full or the wait over), an expensive statement refused with error 1040", err)
			h.observeRoute(RouteRefused, reason)
			return nil, mysql.NewError(mysql.ER_CON_COUNT_ERROR, err.Error())
		}
		h.routeWarn("busy", "Engine Routing: the copy was busy (every slot taken, and the line for one full or the wait over), an expensive statement forwarded to mysql", err)
		return ops.forward(reason, detail+err.Error())
	}
	if err != nil && h.heavy.spatial && strings.Contains(err.Error(), sqlsandbox.SpatialRefusal) && !errors.Is(ctx.Err(), context.Canceled) {
		// A row in another SRID, a point on a side of a polygon, ...: known
		// only by its values, once the copy has run the statement, perhaps
		// all of it. Not a fault, and not to be paid for again. MySQL gets the
		// whole time limit, as if the statement had gone to it first, so this
		// is read before the limit is: the copy may have spent all of it.
		if strings.Contains(err.Error(), sqlsandbox.SpatialRefusalMath) {
			// Not a value: the copy's machine, for every statement with the
			// function (#3713).
			h.spatialCopyMath = true
			h.routeWarn("spatial-math-copy", spatialMathCopy, nil)
			return ops.forwardAnew(RouteReasonVeto, "veto: "+readrouter.VetoSpatialMath+": "+shortErr(err))
		}
		if strings.Contains(err.Error(), sqlsandbox.SpatialRefusalEllipsoid) {
			// The same of ST_Distance, which the copy goes on answering over
			// SRID 0.
			h.ellipsoidCopyMath = true
			h.routeWarn("spatial-ellipsoid-copy", ellipsoidMathCopy, err)
			return ops.forwardAnew(RouteReasonVeto, "veto: "+readrouter.VetoSpatialEllipsoid+": "+shortErr(err))
		}
		if spatialFP != "" {
			h.rememberSpatial(spatialFP)
			h.routeWarn("spatial-value", "Engine Routing: the copy started an expensive spatial statement and met a value it does not answer as MySQL does, so MySQL answered it; "+
				"statements of the same shape go straight to MySQL for the rest of this connection", err, "statement", spatialFP)
		}
		return ops.forwardAnew(RouteReasonCopySpatialValue, readrouter.VetoSpatialValue+": "+shortErr(err))
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || (err != nil && ctx.Err() != nil) {
		// The statement ended, in the line or on the copy, before the copy
		// answered (RouteReasonCancelled). Not a fault of the copy, and not
		// forwarded: a client that gives up on a long line must not turn
		// its wait into a read on the source, nor a router that stops into
		// one read there per statement that waited.
		h.logger.Debug("Engine Routing: a statement for the copy ended before the copy answered; not forwarded", "err", err)
		h.observeRoute(RouteRefused, RouteReasonCancelled)
		return nil, h.freeSQLError(err)
	}
	if err != nil && strings.Contains(err.Error(), sqlsandbox.AvgRefusal) {
		// The copy's average refused its argument (#3388), most likely in an
		// expensive statement let past AvgVeto: AVG's veto, not a fault of
		// the copy, and no warning.
		return ops.forward(RouteReasonVeto, "veto: "+readrouter.VetoAvgRefused)
	}
	if err != nil && strings.Contains(err.Error(), sqlsandbox.DivisionRefusal) {
		// The copy's division refused a side that is not a whole number or
		// a DECIMAL (a DOUBLE, text, a date), or a quotient past the digits
		// it works with. The veto's case, as before the copy was sent the
		// division as its macro, not a fault of the copy: no warning, which
		// would use up the one a fault of the copy gets.
		why := readrouter.VetoDivisionSide
		if strings.Contains(err.Error(), sqlsandbox.DivisionRefusalDigits) {
			why = readrouter.VetoDivisionDigits
		}
		return ops.forward(RouteReasonVeto, "veto: "+why)
	}
	if err != nil {
		// The slow path is always right: whatever the copy could not do
		// (a construct DuckDB lacks, a missing table, a timeout, a result
		// over the cap), MySQL does.
		if h.heavy.why() != "" {
			// Its own warning: a statement let past a veto the copy may not
			// read must not use up the one a fault of the copy gets.
			h.routeWarn("copy-heavy", "Engine Routing: copy refused an expensive statement it was let past a veto or a refusal for, forwarded to mysql", err)
		} else {
			h.routeWarn("copy", "Engine Routing: copy refused an expensive statement, forwarded to mysql", err)
		}
		return ops.forward(RouteReasonCopyRefused, "copy refused: "+shortErr(err))
	}
	// The copy's side of the trace: forwarded statements log their reason,
	// so a copy-served one must too, or the log reads as if nothing ever
	// reached the copy.
	if why := h.copyReason(unchangedWithin); why == RouteReasonHeavyOnCopy {
		h.logger.Debug("Engine Routing: served by the copy, expensive on the source, though the copy may answer otherwise",
			"reason", d.Reason, "construct", h.heavy.why())
		h.observeRoute(RouteCopy, RouteReasonHeavyOnCopy)
	} else if unchangedWithin > 0 {
		// Its own reason: the copy answering past the limit has to show in
		// the tally, or a snapshot that is never refreshed reads as fresh.
		h.logger.Debug("Engine Routing: served by the copy", "reason", d.Reason+"; "+tooOld+", and the statement's tables are unchanged since their snapshot")
		h.observeRoute(RouteCopy, RouteReasonTablesUnchanged)
	} else {
		h.logger.Debug("Engine Routing: served by the copy", "reason", d.Reason)
		h.observeRoute(RouteCopy, RouteReasonExpensivePlan)
	}
	h.mu.Lock()
	h.routeLastForwarded = false
	h.mu.Unlock()
	return res, nil
}

// pastMaxCopyAge says what a snapshot taken at `at` means for a statement
// that is headed for the copy. unchangedWithin is zero for one within the
// limit; past it, it is the limit, and tooOld the sentence for a statement
// the copy then declines.
//
// A snapshot older than the limit is not the end (#2085): a table with
// no change since its snapshot reads the same on the copy as on MySQL,
// whatever the snapshot's age. The copy is asked for an answer only over
// such tables, and only if capture is known to have read everything the
// source had written at some moment within the limit, so the answer is
// never older than the limit allows. It decides from the tables the
// statement names, which only it knows; when it cannot say so, the
// statement is MySQL's as before.
func (h *Handler) pastMaxCopyAge(at time.Time) (unchangedWithin time.Duration, tooOld string) {
	age := time.Since(at)
	tooOld = fmt.Sprintf("copy is %s old, max %s", age.Round(time.Second), h.routerCfg.MaxCopyAge)
	if age > h.routerCfg.MaxCopyAge {
		unchangedWithin = h.routerCfg.MaxCopyAge
	}
	return unchangedWithin, tooOld
}

// resultFileRoom says whether the copy can send a result from a file now
// (#2575): a FreeSQL that cannot say has no room.
func (h *Handler) resultFileRoom() bool {
	r, ok := h.freeSQL.(interface{ ResultFileRoom() bool })
	return ok && r.ResultFileRoom()
}

// resultOverRowCap says why an expensive statement is not worth trying on
// the copy, or "" when it is: the plan estimates its result
// (readrouter.Decision.ResultRows) above the copy's row cap, so the copy
// would run it and refuse the result. Asked before the copy's snapshot time
// is read, which such a statement then never pays for.
//
// The source's session is read first (what the copy would run under), for
// its sql_select_limit: at or under the cap, the copy cuts the result there
// without an error, as the client asked, so the statement is the copy's as
// before. A session that cannot be read, or one the copy does not
// reproduce, is left to the rungs that own those cases.
func (h *Handler) resultOverRowCap(ctx context.Context, d readrouter.Decision, stmt string) string {
	rowCap := h.freeSQL.RowCap()
	if rowCap <= 0 || d.ResultRows <= int64(rowCap) {
		return ""
	}
	rs, err := h.ensureSession(ctx)
	if err != nil || rs.differs != "" || rs.collationBlocks(stmt) {
		return ""
	}
	if limit := rs.vars.selectLimit; limit > 0 && limit <= uint64(rowCap) {
		return ""
	}
	return fmt.Sprintf("the plan returns about %d rows, over the copy's row cap of %d: not tried on the copy", d.ResultRows, rowCap)
}

// readOnlyRefusal is the read-only gate (RouterConfig.ReadOnly): nil when the
// mode is off or the statement is a read, else the error the client gets. It
// is called at the two places a statement's text can reach the Router (route,
// for a text statement and for each execution of a prepared one, and
// prepareRouted), BEFORE any of the Router's methods. The error is MySQL's
// own code for "an option of this server prevents the statement" (1290) and
// names the flag, so the reader knows what refused it and how to change it.
func (h *Handler) readOnlyRefusal(qstr string) error {
	if !h.routerCfg.ReadOnly {
		return nil
	}
	why := readrouter.ReadOnlyRefusal(qstr)
	if why == "" {
		return nil
	}
	return h.refuseReadOnly(why)
}

// refuseReadOnly is the read-only refusal for the given reason.
func (h *Handler) refuseReadOnly(why string) error {
	// The reason alone: it is fixed text and known keywords, where the
	// statement's first word can be anything the client typed.
	h.logger.Debug("Engine Routing: refused by read-only mode", "reason", why)
	h.observeRoute(RouteRefused, RouteReasonReadOnly)
	msg := "this port is read-only (--route-read-only) and refused the statement: " + why + ". Nothing was sent to the source."
	h.mu.Lock()
	h.routeRefusal = msg
	h.mu.Unlock()
	return mysql.NewError(mysql.ER_OPTION_PREVENTS_STATEMENT, msg)
}

// clearRefusal forgets the last read-only refusal: the statement now
// starting replaces it as "the last statement".
func (h *Handler) clearRefusal() {
	h.mu.Lock()
	h.routeRefusal = ""
	h.mu.Unlock()
}

// refusalDiagnostics is SHOW WARNINGS after a read-only refusal: one row,
// the way MySQL shows the error of the statement before.
func refusalDiagnostics(msg string) (*mysql.Result, error) {
	rs, err := mysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"},
		[][]any{{"Error", int64(mysql.ER_OPTION_PREVENTS_STATEMENT), msg}})
	if err != nil {
		return nil, fmt.Errorf("show warnings: %w", err)
	}
	return &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
}

// routeWarn logs a fallback that hides an operational problem (the feature
// is on, yet the copy never answers) once per key per connection, so a
// broken copy path is visible without debug logging and without a line per
// statement. attrs are more keys and values for the line.
func (h *Handler) routeWarn(key, msg string, err error, attrs ...any) {
	h.mu.Lock()
	if h.routeWarned == nil {
		h.routeWarned = map[string]bool{}
	}
	seen := h.routeWarned[key]
	h.routeWarned[key] = true
	h.mu.Unlock()
	if seen {
		return
	}
	if err != nil {
		attrs = append(attrs, "err", err)
	}
	h.logger.Warn(msg, append(attrs, "note", "logged once per connection")...)
}

// forward sends the statement to MySQL and hands its result back as is. A
// resultset is streamed to the client as it arrives (the handler's conn is
// the sink), so a forwarded SELECT * never sits whole in the capture
// process. The decision is observed under its closed-vocabulary reason
// (RouteReason*) and the detail is logged at debug: it is the trace a
// routing decision leaves.
func (h *Handler) forward(ctx context.Context, qstr string, reason RouteReason, detail string) (*mysql.Result, error) {
	return h.forwardWith(qstr, reason, detail, false, func(sink readrouter.RowSink) (*mysql.Result, error) {
		return h.router.Forward(ctx, qstr, sink)
	})
}

// forwardWith is forward for any way of running a statement on the source:
// run executes it, streaming rows through the sink it is given. stmt is the
// client's statement (a prepared one's template), for what it may do to the
// transaction it runs in (noteSent). binary says
// the client is reading a prepared statement's answer, so the rows go out in
// the binary encoding.
func (h *Handler) forwardWith(stmt string, reason RouteReason, detail string, binary bool, run func(readrouter.RowSink) (*mysql.Result, error)) (*mysql.Result, error) {
	return h.forwardInto(stmt, reason, detail, binary, nil, run)
}

// forwardInto is forwardWith. extra, when set, is one row the port adds
// after the source's (the note on SHOW WARNINGS, #3435): the rows are then
// gathered here, never streamed, and handed back with it under the source's
// own column definitions. Only for a small answer.
func (h *Handler) forwardInto(stmt string, reason RouteReason, detail string, binary bool, extra []any, run func(readrouter.RowSink) (*mysql.Result, error)) (*mysql.Result, error) {
	h.logger.Debug("Engine Routing: forwarded to mysql", "reason", detail)
	h.mu.Lock()
	h.routeLastForwarded = true
	h.mu.Unlock()
	var sink readrouter.RowSink
	var buf *readrouter.BufferSink
	if h.conn != nil && extra == nil {
		w := newStreamWriterFields(h.out(), nil)
		w.status = h.SessionStatus()
		w.binary = binary
		sink = w
	} else {
		buf = &readrouter.BufferSink{}
		sink = buf
	}
	// What the statement may do to the transaction it runs in, for a later
	// statement with the copy hint (copyhinttx.go): recorded before it is
	// sent, taken in again with the source's answer when it succeeds.
	h.noteSent(stmt)
	res, err := run(sink)
	if err == nil {
		h.noteAnswered(stmt)
	}
	// Observed AFTER the forward, so a source nobody reached is counted as
	// such: with the upstream lost (or never opened: wrong credentials, the
	// source down) every statement fails with 2006, and tallying those under
	// the rung's own reason would read as "MySQL answered N" while nothing
	// did. Still exactly one observation per statement.
	if err != nil && readrouter.IsLost(err) {
		reason = RouteReasonUpstreamLost
	}
	h.observeRoute(RouteMySQL, reason)
	if err != nil {
		if reason == RouteReasonUpstreamLost {
			h.routeWarn("lost", "Engine Routing: the connection to the source was lost; this client connection answers 2006 until it reconnects", err)
		}
		return nil, err
	}
	if res != nil && res.Resultset != nil {
		// A forwarded result set carries MySQL's warning count; put it on
		// the connection like a copy result does (see setWarnings), before
		// go-mysql writes the trailing EOF from this result.
		h.putWireWarnings(res.Warnings)
		h.wireForwarded = true
		if buf != nil && res.Resultset.StreamingDone {
			// No connection to stream to and the router streamed through
			// the buffer: hand back a buffered resultset.
			names := make([]string, len(buf.Fields))
			for i, f := range buf.Fields {
				names[i] = string(f.Name)
			}
			rows := buf.Rows
			if extra != nil && len(extra) == len(buf.Fields) {
				rows = append(rows, extra)
			}
			rs, err := mysql.BuildSimpleTextResultset(names, rows)
			if err != nil {
				return nil, err
			}
			if extra != nil {
				// The source's column definitions, not the builder's guess
				// from the cells, which are all text.
				for i, f := range buf.Fields {
					rs.Fields[i].Type, rs.Fields[i].Flag, rs.Fields[i].Charset = f.Type, f.Flag, f.Charset
				}
			}
			if binary {
				// The text builder guessed the types; the source's own
				// definitions are the ones to encode under.
				for i, f := range buf.Fields {
					rs.Fields[i].Type, rs.Fields[i].Flag, rs.Fields[i].Charset = f.Type, f.Flag, f.Charset
				}
				if rs, err = binaryResultset(rs); err != nil {
					return nil, err
				}
			}
			return &mysql.Result{Status: res.Status, Warnings: res.Warnings, Resultset: rs}, nil
		}
	}
	return res, nil
}

func shortErr(err error) string {
	var me *mysql.MyError
	if errors.As(err, &me) {
		return fmt.Sprintf("%d %s", me.Code, me.Message)
	}
	return err.Error()
}

// BindFreeSQL enables free SQL on this connection. Call once after the
// handshake, like BindActor; f must be non-nil.
func (h *Handler) BindFreeSQL(f FreeSQL) {
	h.freeSQL = f
	h.freeSQLWhyNot = ""
}

// BindTimeTravelGate binds a per-statement check that may refuse the
// time-travel schemas (_flashback, _snapshot, _diff) on this connection: the
// console port refuses them for a server that hides tables and columns
// (#2529), since they read the index and the snapshot directly. A nil gate,
// or one that returns "", refuses nothing.
func (h *Handler) BindTimeTravelGate(gate func() string) {
	h.timeTravelGate = gate
}

// timeTravelRefused is the gate's refusal as a MySQL error, or nil.
func (h *Handler) timeTravelRefused() error {
	if h.timeTravelGate == nil {
		return nil
	}
	if why := h.timeTravelGate(); why != "" {
		return mysql.NewError(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, why)
	}
	return nil
}

// BindFreeSQLUnavailable records why this connection has no free SQL, so
// the 1235 refusal says it instead of only "time travel only".
func (h *Handler) BindFreeSQLUnavailable(why string) {
	h.freeSQL = nil
	h.freeSQLWhyNot = why
}

// notTimeTravelError is the refusal for an ordinary statement with no
// FreeSQL bound: the pre-free-SQL 1235, plus the reason when one is known.
func (h *Handler) notTimeTravelError(qstr string) error {
	msg := fmt.Sprintf("this server only handles _flashback / _snapshot / _diff virtual-schema queries; got: %s",
		strings.TrimSpace(qstr))
	if h.freeSQLWhyNot != "" {
		msg += "; SQL on the copy is unavailable here: " + h.freeSQLWhyNot
	}
	return mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, msg)
}

// runFreeSQL serves one ordinary statement through the bound FreeSQL, on a
// port with no router: the copy's answer goes out under the names MySQL
// would head its columns with (nameAsMySQL, #3451), read from the
// statement as the client wrote it, or as it was prepared.
func (h *Handler) runFreeSQL(schema, qstr string) (*mysql.Result, error) {
	res, err := h.runFreeSQLRouted(schema, qstr, nil, false, false, false, false, "", 0)
	if err == nil {
		written := qstr
		if h.preparedText != "" {
			written = h.preparedText
		}
		h.nameAsMySQL(res, written)
	}
	return res, err
}

// avgNotTaken reports whether err, the copy's answer to a statement with its
// AVGs written as the exact average (#3515), says the copy did not take one
// as written there, before it read a row: the macro's own refusal, or the
// engine refusing the statement as it reads and binds it (a macro over a
// window or with a FILTER, which only an aggregate takes). Run as written,
// such a statement is answered as it was before AVG was rewritten, or gets
// the error it got then. Errors that come later (a row cap, a cancel, a busy
// copy) are the statement's.
func avgNotTaken(err error) bool {
	msg := err.Error()
	for _, s := range []string{sqlsandbox.AvgRefusal, "Binder Error", "Parser Error", "Catalog Error", "is a Macro Function"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// copyText is the statement the routing ladder sends the copy: the client's
// text with its backtick-quoted names in double quotes and STRAIGHT_JOIN
// written as the join it means (readrouter.ForCopy), the two things
// translated from MySQL's dialect. The ladder vetoes every
// statement the rewrite refuses before it gets here; the error is for a
// caller that did not, and reads as one more refusal by the copy.
func copyText(qstr string, o readrouter.CopyOptions) (string, error) {
	text, why := readrouter.ForCopyOpts(qstr, o)
	if why != "" {
		return "", fmt.Errorf("not sent to the copy: %s", why)
	}
	return text, nil
}

// runFreeSQLRouted is runFreeSQL with the routing reason when there is one.
// The copy runs the statement it is given: the routing ladder hands it the
// client's text with backtick-quoted names and STRAIGHT_JOIN rewritten
// (copyText); a client on the port without routing gets the same rewrite
// here when it can be made with certainty, and its own text otherwise, plus
// LIMIT offset, count written LIMIT count OFFSET offset, DATE_FORMAT written
// strftime and DATEDIFF written date_diff (#2628), and AVG and ROUND of AVG
// written as the copy's exact average (#3515).
// Nothing else is translated from MySQL's dialect, and a statement the copy
// refuses is the caller's to forward. unchangedWithin is sqlsandbox.Session.UnchangedWithin (#2085).
//
// types is sqlsandbox.Session.Types: the routing layer's reading of the
// client's own statement, nil for a port without routing.
//
// toFile is sqlsandbox.Session.ResultToFile (#2575): a result past the
// memory cap comes back as a file, and served is then its header alone,
// with the rows waiting in h.spooled for sendSpooled. The caller that
// passes it calls sendSpooled once nothing can be forwarded any more.
//
// binary is sqlsandbox.Session.BinaryResult: the caller turns the answer
// into a prepared statement's, so less of it is held in memory.
//
// straightJoin: the client's statement holds a STRAIGHT_JOIN in any form
// (readrouter.HasStraightJoin), which qstr, rewritten for the copy, no
// longer does. The copy then never picks the join order by shape.
func (h *Handler) runFreeSQLRouted(schema, qstr string, types sqlsandbox.ColumnTypes, keepJoinOrder, straightJoin, toFile, binary bool, routeReason string, unchangedWithin time.Duration) (served *mysql.Result, refused error) {
	if h.router == nil {
		// Where the copy answers alone, this is the statement's answer: the
		// copy's when it is served, a refusal otherwise, including one made
		// after the copy ran (the row cap, the results held). A routing
		// connection's answer is the ladder's decision (observeRoute).
		started := time.Now()
		defer func() {
			side := string(RouteCopy)
			if refused != nil {
				side = string(RouteRefused)
			}
			h.noteAnswer(side)
			if c, ok := h.freeSQL.(answerCounter); ok {
				// A client's own probe, whose error the client expects and
				// ignores, is an answer and not a failure, as on the branch
				// that forwards to MySQL (#2565, #3608). The client still
				// gets the error, and qstr is the text the copy ran: with
				// the copy hint taken out (handleQuery).
				c.NoteAnswered(time.Since(started), refused != nil && !clientProbe(qstr, refused))
			}
		}()
	}
	if !h.routed() {
		// Where the copy answers alone there is no MySQL to send a
		// statement written for MySQL to: one the copy would answer
		// differently, without an error, is refused with what to write
		// instead (#2532). A routed connection's ladder vetoes it to MySQL.
		if r, refused := readrouter.UnroutedVeto(qstr); refused {
			return nil, mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, r.Message())
		}
	}
	// Before anything is run (#2241): a statement whose result the port has
	// no room to hold is refused here, not after the copy answered it.
	if err := h.cfg.ResultBudget.admit(h.logger); err != nil {
		return nil, h.resultsHeld(err)
	}
	ctx, cancel := h.queryContext()
	defer cancel()
	stmt, schema := rewriteForDuckDB(qstr, schema)
	showRewritten := stmt != qstr
	// avgAsWritten is the text the copy is sent with every AVG as written,
	// when the copy is sent its exact average instead (#3515); "" otherwise.
	var avgAsWritten string
	if !h.routed() && !showRewritten {
		// The port without routing reads MySQL's names as the routing
		// ladder does (readrouter.ForCopy): backtick-quoted names in double
		// quotes, STRAIGHT_JOIN as the join it means, and the written join order
		// kept when every join is one (readrouter.KeepsJoinOrder). A statement the rewrite would only guess at runs as
		// written, as it always did here: the refusal is not an error. So
		// does one the copy reads otherwise than MySQL in a way the rewrite
		// cannot see (copyReadsOtherwise): a backtick-quoted word inside
		// what the copy takes for a string or a comment would be rewritten
		// there.
		// LIMIT offset, count is written LIMIT count OFFSET offset, the
		// copy's only spelling, and DATE_FORMAT and DATEDIFF the copy's
		// calls that answer the same, where the rewrite is certain (#2628).
		// And AVG as the routing ladder writes it (#3515): the copy's exact
		// average, a DECIMAL with MySQL's decimals, and ROUND of it rounded
		// once, as MySQL rounds it. The copy's own avg is a DOUBLE, so
		// ROUND(AVG(amount), 2) of a DECIMAL(10,2) printed 255.3 where MySQL
		// prints 255.30. An AVG the rewrite cannot write so (a comment before
		// its parenthesis) leaves every AVG as written and the rest
		// rewritten, as before; an AVG the copy refuses to average is run
		// again as written below (avgAsWritten).
		if !copyReadsOtherwise(qstr) {
			o := readrouter.CopyOptions{LimitOffsetComma: true, MySQLDateFunctions: true, MySQLAvg: true}
			text, why := readrouter.ForCopyOpts(qstr, o)
			if why != "" {
				o.MySQLAvg = false
				text, why = readrouter.ForCopyOpts(qstr, o)
			}
			if why == "" && text != qstr {
				stmt = text
				keepJoinOrder = readrouter.KeepsJoinOrder(qstr)
				if o.MySQLAvg {
					o.MySQLAvg = false
					if plain, pwhy := readrouter.ForCopyOpts(qstr, o); pwhy == "" && plain != text {
						avgAsWritten = plain
					}
				}
			}
		}
	}
	if !h.routed() {
		// What the copy is about to run still holds MySQL's LIMIT offset,
		// count: not rewritten above, or sent as written. The copy only
		// fails on it, in its own words; this says how to write it.
		if r, refused := readrouter.UnroutedLimitVeto(stmt); refused {
			return nil, mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, r.Message())
		}
		// Likewise MySQL's DATE_FORMAT and two-argument DATEDIFF, which the
		// copy does not have.
		if r, refused := readrouter.UnroutedFunctionVeto(stmt); refused {
			return nil, mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, r.Message())
		}
	}
	// What the connection set for itself (#2035). Under routing: the
	// source's session as read back just before this statement was sent
	// here (#2082, routedsession.go).
	h.mu.Lock()
	vars := h.sessVars
	h.mu.Unlock()
	sess := vars.session()
	if showRewritten {
		// A SHOW this port rewrote into a SELECT: sql_select_limit limits
		// SELECTs, and the client did not send one.
		sess.SelectLimit = 0
		if showDatabasesRE.MatchString(qstr) {
			// The schema list holds no time and reads no table, and it is
			// the way out of every dead end (rewriteForDuckDB): it must not
			// be refused because some table cannot be read under the
			// connection's zone.
			sess = sqlsandbox.Session{}
		}
	}
	// Under routing the client expects MySQL's answer: a star over a table
	// whose columns the copy cannot return as MySQL does is refused there,
	// and the refusal is the caller's to forward (#2111).
	// Asked of the connection, not of the reason text: a routing connection
	// only ever gets here from the ladder.
	sess.StrictStar = h.routed()
	// An expensive statement sent as text, decided by the routing ladder
	// (heavy.go).
	sess.HeavyOnCopy = h.routed() && h.heavy.on
	// Its spatial calls are the copy's macros (the ladder's, #3711).
	sess.MySQLSpatial = h.routed() && h.heavy.spatial
	sess.Types = types
	// The client wrote STRAIGHT_JOIN, which qstr no longer holds (copyText
	// rewrote it): the copy makes the joins in the order written, as MySQL.
	sess.KeepJoinOrder = keepJoinOrder
	// What the routing ladder sends to the copy has its join order picked
	// from the shape of its FROM before it runs (sqlsandbox's
	// JoinOrderByShape): the copy's planner, reading the tables through
	// views, picked orders for CH-benCHmark Q5, Q8 and Q21 that ran out of
	// memory, and MySQL then answered them later than it would have alone.
	// A STRAIGHT_JOIN the client wrote, in any form, leaves the order to
	// the client: kept as written where the copy can keep it
	// (KeepJoinOrder), planned as before where it cannot (SELECT
	// STRAIGHT_JOIN over tables listed with commas, a STRAIGHT_JOIN mixed
	// with other joins), never reordered by shape. A port without routing
	// runs as it always did.
	sess.JoinOrderByShape = h.routed() && !keepJoinOrder && !straightJoin
	// And the filter an OR implies (sqlsandbox's ImpliedInFilters), added
	// to the text the copy runs after the router has decided to send it
	// there: what the router counted and decided is the statement's own.
	sess.ImpliedInFilters = h.routed()
	sess.UnchangedWithin = unchangedWithin
	sess.ResultToFile = toFile
	sess.BinaryResult = toFile && binary // what it bounds is the file's
	res, err := h.freeSQL.Run(ctx, stmt, schema, sess)
	if err != nil && !h.routed() && !showRewritten {
		// An alias written without AS that is one of the copy's keywords
		// (SELECT SUM(x) value, #3973): refused before anything ran, and run
		// again with the AS written. Ahead of the AVG below, whose text
		// would be refused for the same alias. Refused as a syntax error
		// again, the first error is the one about the client's own text.
		if text := withAliasesAS(stmt, err); text != "" {
			h.logger.Debug("free sql: the copy refused the statement's syntax; run with AS before its aliases", "err", err)
			again, aerr := h.freeSQL.Run(ctx, text, schema, sess)
			if !sqlsandbox.IsSyntaxError(aerr) {
				res, err = again, aerr
				if avgAsWritten != "" {
					avgAsWritten = aliasesWithAS(avgAsWritten)
				}
			}
		}
	}
	if err != nil && avgAsWritten != "" && avgNotTaken(err) {
		// The copy does not average this as MySQL does (text, a date, a
		// DECIMAL of more than 14 decimals, a sum past 33 digits), or does
		// not take the macro where the AVG stands (a window, a FILTER), and
		// there is no MySQL to send it to: it is answered as before, by the
		// copy's own avg.
		if res.Spool != nil {
			h.closeSpool(res.Spool)
		}
		h.logger.Debug("free sql: the copy did not take an AVG as MySQL's; run with AVG as written", "err", err)
		res, err = h.freeSQL.Run(ctx, avgAsWritten, schema, sess)
	}
	if err == nil && sess.HeavyOnCopy {
		h.heavy.waived = res.Waived
	}
	if res.Spool != nil {
		// The file is this statement's until it is handed to sendSpooled;
		// every other way out of here removes it.
		kept := false
		defer func() {
			if !kept {
				h.closeSpool(res.Spool)
			}
		}()
		if !toFile {
			// Only a bug gets here: nothing asked for a file.
			return nil, fmt.Errorf("free sql: the copy answered from a file nobody asked for")
		}
		defer func() {
			if refused == nil {
				digits, _ := answerDateDigits(res)
				h.spooled = &spooledAnswer{spool: res.Spool, columns: res.Columns, loc: vars.loc, digits: digits}
				kept = true
			}
		}()
	}
	var differ *sqlsandbox.ColumnsDifferError
	var changed *sqlsandbox.MayHaveChangedError
	if errors.As(err, &differ) || errors.As(err, &changed) {
		// Handed back as it is: the routing ladder tells it from a fault.
		return nil, err
	}
	var behind *sqlsandbox.BehindSourceError
	if h.routed() && errors.As(err, &behind) {
		// Under routing the server's limit on how far behind the copy may
		// answer (#2777) is the ladder's: it sends the statement to MySQL. A
		// connection that does not route gets the reason as its error below.
		return nil, err
	}
	if h.routed() && errors.Is(err, sqlsandbox.ErrBusy) {
		// Under routing a busy copy is the ladder's to tell from a fault too
		// (#2112). Asked of the connection, like StrictStar above. A
		// connection that does not route gets error 1203 below.
		return nil, err
	}
	if h.routed() && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		// So is a statement that ended before the copy answered
		// (RouteReasonCancelled): turned into the client's error here, the
		// ladder would read it as the copy refusing and forward it.
		return nil, err
	}
	if err != nil {
		return nil, h.freeSQLError(err)
	}
	if routeReason != "" && (res.Truncated || res.TruncatedCells > 0) {
		return nil, errCopyTruncated
	}
	if res.Truncated {
		// The result did not fit the row cap (#2037). It is refused, not
		// returned short: a client that does not read warnings would take the
		// first rows for the whole answer. The one cut that is NOT an error
		// never gets here: a connection that SET sql_select_limit at or under
		// the cap asked for it, and the executor does not report that cut as
		// Truncated (sqlsandbox.Session.SelectLimit).
		return nil, rowCapError(qstr, len(res.Rows), vars.selectLimit)
	}
	if res.TruncatedBinary > 0 {
		// A binary value past the cell cap arrives as its first bytes with
		// nothing to mark the cut, which a text cell has: a client would
		// store them as the whole value (#3733). Refused, as a result past
		// the row cap is. (Under routing MySQL has answered already.)
		return nil, mysql.NewError(mysql.ER_TOO_BIG_SELECT, fmt.Sprintf("the result holds %d binary value(s) longer than %d bytes, the most "+
			"this port returns for one value, and is not returned cut; leave that column out of the statement, or read it from MySQL",
			res.TruncatedBinary, sqlsandbox.MaxCellBytes))
	}
	if _, unknown := answerDateDigits(res); unknown >= 0 && h.routed() {
		// Under routing the client expects MySQL's column definitions: a
		// date and time whose digits the copy cannot tell is MySQL's to
		// answer (#2849). A decision about the statement, not a fault of the
		// copy, as a star's columns are (#2111).
		return nil, &sqlsandbox.ColumnsDifferError{Reason: fmt.Sprintf("the copy does not answer this statement: it cannot tell how many "+
			"fractional seconds MySQL declares its column %d (%s) with", unknown+1, res.Columns[unknown].Name)}
	}
	if res.Spool != nil {
		// A result in a file is sent after the routing ladder is done, when
		// nothing can be forwarded any more: what freeSQLResultset refuses
		// for rows in memory is looked for in the file now.
		if err := spoolNotFinite(res.Spool, res.Columns); err != nil {
			if errors.Is(err, errNotFinite) {
				return nil, notFiniteRefusal(err)
			}
			if errors.Is(err, errFloatCell) {
				h.logger.Error("free sql: a FLOAT or DOUBLE cell of a large result is not a number", "err", err)
				return nil, fmt.Errorf("free sql: build resultset: %w", err)
			}
			// Under routing the ladder forwards the statement to MySQL.
			h.logger.Warn("free sql: a large result's file could not be read; not sent", "err", err)
			return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("the result could not be read: %v", err))
		}
	}
	rs, err := freeSQLResultset(res, vars.loc, binary || h.buffered)
	if errors.Is(err, errNotFinite) {
		return nil, notFiniteRefusal(err)
	}
	if err != nil {
		// Only a worker bug (a row with the wrong column count, a FLOAT or
		// DOUBLE cell that is no number) gets here.
		h.logger.Error("free sql: build resultset", "err", err)
		return nil, fmt.Errorf("free sql: build resultset: %w", err)
	}
	if narrowResults, _ := h.narrowSession(); narrowResults && h.routed() {
		// The source's session takes its results in utf8mb3 (#2917,
		// utf8mb3.go): an answer MySQL would have sent with a '?' in it is
		// not sent, and the rest is declared as MySQL declares it.
		if err := narrowAnswerCheck(rs, res, vars.loc); err != nil {
			return nil, err
		}
		declareUTF8MB3(rs.Fields, res.Columns)
	}
	out := &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}
	// Counted from here until its answer is written (#2241). Before the
	// warnings and the audit record below: a result refused here was never
	// served, and must leave neither. A result in a file holds no memory
	// here: its rows are read from disk as they are sent.
	if res.Spool == nil {
		if err := h.holdResult(out); err != nil {
			return nil, h.resultsHeld(err)
		}
	}
	var warnings []string
	if res.TruncatedCells > 0 {
		warnings = append(warnings, fmt.Sprintf("%d cell(s) longer than this server's cap were cut; each ends with a marker", res.TruncatedCells))
	}
	code := uint16(mysql.ER_WARN_TOO_MANY_RECORDS)
	if res.Note != "" {
		// The answer is from an earlier copy (#2210). A note of the port's
		// own: MySQL has no code for it, so 1105, unless a cut cell's 1262
		// is the other warning of this statement.
		warnings = append(warnings, res.Note)
		if res.TruncatedCells == 0 {
			code = mysql.ER_UNKNOWN_ERROR
		}
	}
	if res.PrintNote != "" {
		// A column printed without the decimals or zero padding MySQL
		// gives it (#2829): a note of the port's own too, 1105 for the same
		// reason (MySQL has no code for it, and 1265, data truncated, would
		// say the value was cut, which it is not).
		warnings = append(warnings, res.PrintNote)
		if res.TruncatedCells == 0 {
			code = mysql.ER_UNKNOWN_ERROR
		}
	}
	h.setWarningsCoded(code, warnings)
	h.recordFreeSQL(qstr, schema, res, routeReason)
	return out, nil
}

// resultsHeld is the port's result budget's refusal as this connection
// returns it: under read routing as it is, a busy copy for the ladder to
// tell from a fault (#2112); else MySQL's "try again" code.
func (h *Handler) resultsHeld(err error) error {
	if h.routed() {
		return err
	}
	return h.freeSQLError(err)
}

// rowCapError is the refusal for a result with more rows than the port's row
// cap: MySQL's own code for a SELECT it will not run to the end (1104), the
// cap, and the ways out. rowCap is the cap itself: a result cut there holds
// exactly that many rows. The ways out depend on the statement: a SELECT
// takes a LIMIT, or the connection's sql_select_limit; a listing (SHOW,
// DESCRIBE, SUMMARIZE) takes neither, so it is pointed at the catalog, which
// does. selectLimit is the connection's sql_select_limit (0 when not set),
// named when it is above the cap, because the client that set it expects it
// to have covered this.
func rowCapError(qstr string, rowCap int, selectLimit uint64) error {
	msg := fmt.Sprintf("the result has more than %d rows, the row cap of this port (--sql-port-max-rows where the router runs), and is not returned cut; ", rowCap)
	switch readrouter.LeadingKeyword(qstr) {
	case "SHOW", "DESCRIBE", "DESC", "SUMMARIZE":
		msg += fmt.Sprintf("this statement takes no LIMIT: read the same from the catalog with one "+
			"(SELECT ... FROM information_schema.tables, or information_schema.columns, WHERE ... LIMIT %d)", rowCap)
	default:
		msg += fmt.Sprintf("add a LIMIT of %d or less to the statement, or narrow it. To have a SELECT with no LIMIT of its own cut "+
			"without an error, SET sql_select_limit to %d or less on the connection", rowCap, rowCap)
		if selectLimit > uint64(rowCap) {
			msg += fmt.Sprintf(" (it is %d now, above the cap, so the cap applied)", selectLimit)
		}
	}
	return mysql.NewError(mysql.ER_TOO_BIG_SELECT, msg)
}

// warningsSetter is the part of go-mysql's server.Conn that carries the
// warning count: the EOF packet closing a resultset reads it from the
// CONNECTION (Conn.SetWarnings), never from mysql.Result.Warnings, which is
// written only into an OK packet. A connection bound by BindConn gets the
// count set here; an unbound handler (unit tests) keeps the SHOW WARNINGS
// half alone.
type warningsSetter interface{ SetWarnings(uint16) }

// setWarnings stores what SHOW WARNINGS answers until the next statement and
// puts the count on the connection, so the client's "N warning(s)" shows.
func (h *Handler) setWarnings(msgs []string) {
	h.setWarningsCoded(mysql.ER_WARN_TOO_MANY_RECORDS, msgs)
}

// setWarningsCoded is setWarnings with the code SHOW WARNINGS gives each
// message: the cell cap is MySQL's 1262; a note of the port's own (the
// `_snapshot` order note, #2156) has no MySQL code of its own and takes 1105.
func (h *Handler) setWarningsCoded(code uint16, msgs []string) {
	h.mu.Lock()
	h.lastWarnings = msgs
	h.lastWarningCode = code
	if len(msgs) > 0 {
		// Warnings of this port's own: SHOW WARNINGS must answer them, not
		// forward to MySQL for an earlier routed statement's (#2156: a
		// `_snapshot` note after a forwarded read).
		h.routeLastForwarded = false
	}
	// Called when a statement starts and when the copy answered one: either
	// way the refusal of an earlier statement is no longer the last word,
	// nor the note of who answered it (#3435), which is added after this.
	h.routeRefusal = ""
	h.answerNote = ""
	h.mu.Unlock()
	h.putWireWarnings(uint16(min(len(msgs), math.MaxUint16)))
	// A count of the port's own (the copy's, or its note) put on the
	// connection after rows MySQL sent: ReleaseResult must keep it
	// (TestCopyHint_warningsAndNote_3436).
	h.wireForwarded = false
}

// showWarnings answers SHOW WARNINGS the way MySQL does: Level, Code,
// Message rows, none when the last statement raised nothing. The one warning
// a copy result raises is a cell cut at the cell cap. Only a
// handler with free SQL bound answers this way; without it SHOW WARNINGS
// stays handshake noise (an empty OK), as it always was.
func (h *Handler) showWarnings() (*mysql.Result, error) {
	h.mu.Lock()
	msgs, code, note := h.lastWarnings, h.lastWarningCode, h.answerNote
	h.mu.Unlock()
	cols := []string{"Level", "Code", "Message"}
	var rows [][]any
	for _, msg := range msgs {
		rows = append(rows, []any{"Warning", int64(code), msg})
	}
	if note != "" {
		// Who answered (#3435), after the statement's own warnings.
		rows = append(rows, noteRow(note, false))
	}
	rs, err := mysql.BuildSimpleTextResultset(cols, rows)
	if err != nil {
		return nil, fmt.Errorf("show warnings: %w", err)
	}
	return &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
}

var (
	useStatementRE  = regexp.MustCompile("(?is)^\\s*use\\s+(`[^`]+`|[^\\s;`]+)\\s*;?\\s*$")
	showWarningsRE  = regexp.MustCompile(`(?is)^\s*show\s+warnings\s*;?\s*$`)
	showDatabasesRE = regexp.MustCompile(`(?is)^\s*show\s+(?:databases|schemas)\s*;?\s*$`)
	// SHOW COLUMNS FROM t [FROM s] / SHOW FIELDS FROM t: the forms a MySQL
	// client sends to describe a table. DuckDB spells it DESCRIBE [s.]t.
	showColumnsRE = regexp.MustCompile(`(?is)^\s*show\s+(?:columns|fields)\s+(?:from|in)\s+(\S+)(?:\s+(?:from|in)\s+(\S+))?\s*;?\s*$`)
)

// showDatabasesSQL lists the schemas the views created, under the column
// name a MySQL client expects from SHOW DATABASES. main stays: the events
// view lives there. DuckDB's own catalog schemas do not.
const showDatabasesSQL = `SELECT DISTINCT schema_name AS "Database" FROM information_schema.schemata ` +
	`WHERE schema_name NOT IN ('information_schema', 'pg_catalog') ORDER BY 1`

// rewriteForDuckDB maps the MySQL metadata statements DuckDB does not
// read to their DuckDB form; everything else passes through unchanged,
// SHOW TABLES and DESCRIBE included, which DuckDB reads as they are. SHOW
// DATABASES runs with NO schema: it needs none, and it must keep working
// when the connection's current database is not in the copy (a default
// seeded from the source DSN, or a typo in -D), since it is the way out.
func rewriteForDuckDB(qstr, schema string) (string, string) {
	if showDatabasesRE.MatchString(qstr) {
		return showDatabasesSQL, ""
	}
	if m := showFullTablesRE.FindStringSubmatch(qstr); m != nil {
		from := strings.Trim(m[1], "`")
		if from == "" {
			from = schema
		}
		if from != "" {
			return showFullTablesSQL(from), schema
		}
	}
	if m := showColumnsRE.FindStringSubmatch(qstr); m != nil {
		table := strings.Trim(m[1], "`")
		schemaPart := strings.Trim(m[2], "`")
		// The dotted spelling, SHOW COLUMNS FROM shop.orders.
		if schemaPart == "" {
			if dot := strings.Index(table, "."); dot > 0 && !strings.HasPrefix(m[1], "`") {
				schemaPart, table = table[:dot], strings.Trim(table[dot+1:], "`")
			}
		}
		if schemaPart != "" {
			return "DESCRIBE " + quoteDuckIdent(schemaPart) + "." + quoteDuckIdent(table), schema
		}
		return "DESCRIBE " + quoteDuckIdent(table), schema
	}
	return qstr, schema
}

// dollarQuote finds what could open a dollar-quoted string on the copy: $$,
// or $tag$ with a tag of any letters, including ones outside ASCII ($é$),
// as the copy accepts. It errs wide on purpose: any $..$ with no space or $
// inside matches, and a match only means the statement runs as written. A
// plain $ in a string ('$5 and $6') does not match.
var dollarQuote = regexp.MustCompile(`\$[^\s$]*\$`)

// dashComment finds -- followed by anything but a space, a tab or a newline,
// or at the end: a comment on the copy, while readrouter's scanner reads a
// comment only when one of those three follows (forcopy.go). A quote after
// it is then a string on one side and comment text on the other. Keep the
// three in step with the scanner.
var dashComment = regexp.MustCompile(`--(?:[^ \t\n]|$)`)

// copyReadsOtherwise reports whether stmt holds something the copy reads
// otherwise than MySQL's reading in readrouter.ForCopy: a dollar-quoted
// string or a -- comment with no space after it. Both err wide on purpose:
// a match only means the statement runs on the copy as written, as it did
// before the plain port rewrote names.
func copyReadsOtherwise(stmt string) bool {
	return dollarQuote.MatchString(stmt) || dashComment.MatchString(stmt)
}

// quoteDuckIdent quotes one name the way DuckDB reads identifiers.
func quoteDuckIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// freeSQLError maps the executor's errors to MySQL wire errors. The two
// shapes a client caused get client-input codes (1064 for a statement the
// sandbox would not run, 1317 for one it stopped), a table named with no
// database on a connection with none is MySQL's 1046; the rest is 1105 with
// the message, except a worker failure, which is replaced (its text can
// carry host paths) and logged.
func (h *Handler) freeSQLError(err error) error {
	var refused *sqlsandbox.RefusedError
	var qerr *sqlsandbox.QueryError
	var timeout *sqlsandbox.TimeoutError
	var werr *sqlsandbox.WorkerError
	var behind *sqlsandbox.BehindSourceError
	switch {
	case errors.As(err, &refused):
		return mysql.NewError(mysql.ER_PARSE_ERROR, refused.Reason)
	case errors.As(err, &behind):
		// The server's limit (#2777), on a connection that does not route
		// (<server>@copy, or Engine Routing off), or for a statement with
		// the copy hint (#3436): the rule the operator set,
		// said to the client, and not a warning in the log per statement.
		h.logger.Debug("free sql: the copy is further behind the source than its server's limit", "reason", behind.Reason)
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, behind.Reason)
	case errors.As(err, &qerr) && qerr.NoDatabase:
		// A table written with no database, on a connection with none
		// (#3514): MySQL's own answer, not the copy's catalog error.
		return mysql.NewError(mysql.ER_NO_DB_ERROR, "No database selected")
	case errors.As(err, &qerr):
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, qerr.Message)
	case errors.As(err, &timeout):
		return mysql.NewError(mysql.ER_QUERY_INTERRUPTED,
			fmt.Sprintf("the query ran longer than this server's cap of %.0f s and was stopped; narrow it", timeout.Limit.Seconds()))
	case errors.Is(err, sqlsandbox.ErrBusy):
		return mysql.NewError(mysql.ER_TOO_MANY_USER_CONNECTIONS, err.Error())
	case errors.Is(err, sqlsandbox.ErrResultTooLarge):
		// The size cap, the one a result under the row cap can still pass:
		// the same code as the row cap, and its number. No command line
		// sets it, so the sandbox's default is the one in force.
		return mysql.NewError(mysql.ER_TOO_BIG_SELECT, fmt.Sprintf("the result is larger than %d MB, the most one statement returns on this port, "+
			"and is not returned cut (a binary value counts for a third more than its bytes); add a LIMIT, select fewer columns, or narrow the statement", sqlsandbox.DefaultLimits().MaxResultBytes>>20))
	case errors.Is(err, context.DeadlineExceeded) && h.cfg.QueryTimeout > 0:
		// This connection's own cap (shorter than the sandbox's), not a cancel.
		return mysql.NewError(mysql.ER_QUERY_INTERRUPTED,
			fmt.Sprintf("the query ran longer than this connection's cap of %.0f s and was stopped; narrow it", h.cfg.QueryTimeout.Seconds()))
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return mysql.NewError(mysql.ER_QUERY_INTERRUPTED, "the query was cancelled")
	case errors.As(err, &werr):
		h.logger.Error("free sql: the SQL worker failed", "err", err)
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, "the SQL worker failed before it could answer; DBTrail's log has the details")
	default:
		// The executor's own refusals (copy not local, no view, too large):
		// the message is written for the reader. Logged too, so a new error
		// shape from a future runner leaves a trace.
		h.logger.Warn("free sql: statement refused", "err", err)
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, err.Error())
	}
}

// freeSQLResultset renders a sandbox result as a MySQL text resultset. The
// cells arrive JSON-shaped (nil, bool, string, json.Number, []any, map); each
// is rendered to text by its column's DuckDB type, and the column
// definitions carry the MySQL type that DuckDB type maps to, so a client
// shows numbers as numbers and dates as dates. Every cell is sent as text
// bytes: BuildSimpleTextResultset fixes a column's wire type from its first
// non-null row, and a column mixing Go types across rows is an error there.
// loc is the session's time zone, nil for UTC: an instant is printed in it.
// binary says the answer is re-encoded for a prepared statement
// (binaryResultset), so a FLOAT or DOUBLE cell keeps its exact value
// (freeSQLCell). A cell MySQL could not send fails the whole result with
// errNotFinite, before anything is written.
func freeSQLResultset(res sqlsandbox.Result, loc *time.Location, binary bool) (*mysql.Resultset, error) {
	names := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		names[i] = c.Name
	}
	if res.Spool != nil {
		// The rows are in a file and go out one by one (sendSpooled): the
		// header alone, typed as it is below for rows in memory, whose
		// every cell is text or NULL and whose types applyDuckType sets.
		rs, err := mysql.BuildSimpleTextResultset(names, nil)
		if err != nil {
			return nil, err
		}
		for i, c := range res.Columns {
			rs.Fields[i].Type = mysql.MYSQL_TYPE_VAR_STRING
			applyDuckType(rs.Fields[i], c.Type)
		}
		digits, _ := answerDateDigits(res)
		applyDateScales(rs.Fields, res, digits)
		return rs, nil
	}
	digits, _ := answerDateDigits(res)
	values := make([][]any, len(res.Rows))
	for i, row := range res.Rows {
		out := make([]any, len(row))
		for j, cell := range row {
			typ := ""
			if j < len(res.Columns) {
				typ = res.Columns[j].Type
			}
			c, err := freeSQLCellDigits(cell, typ, loc, binary, digitsAt(digits, j))
			if err != nil {
				return nil, cellError(err, res.Columns, j, i)
			}
			out[j] = c
		}
		values[i] = out
		// The decoded row is not read again, and every cell above is a copy:
		// let it go now, so a large result is not held twice in the process
		// that captures while its wire form is built. The result is the
		// caller's own (FreeSQL.Run returns a fresh one per statement).
		res.Rows[i] = nil
	}
	rs, err := mysql.BuildSimpleTextResultset(names, values)
	if err != nil {
		return nil, err
	}
	for i, c := range res.Columns {
		if i >= len(rs.Fields) {
			break
		}
		applyDuckType(rs.Fields[i], c.Type)
	}
	applyDateScales(rs.Fields, res, digits)
	return rs, nil
}

// answerDateDigits is, for each column of the copy's answer, the fractional
// seconds its date and time cells are printed with (#2849): the digits MySQL
// declares the column with, where the console could tell them
// (sqlsandbox.Result.DateScales), and -1 for every other column, a date and
// time among them, which is printed as before (as many digits as the value
// needs) and declared with 6. unknown is the first date and time column
// whose digits are not known, -1 when there is none.
//
// The scales are trusted only when they line up with the answer: one per
// column, and a column the console named (a star's) carrying that name.
func answerDateDigits(res sqlsandbox.Result) (digits []int, unknown int) {
	digits = make([]int, len(res.Columns))
	unknown = -1
	aligned := len(res.DateScales) == len(res.Columns)
	for i, c := range res.Columns {
		digits[i] = -1
		if !isTimestampType(c.Type) {
			continue
		}
		if aligned {
			sc := res.DateScales[i]
			if sc.Known && (sc.Name == "" || strings.EqualFold(sc.Name, c.Name)) && sc.Digits >= 0 && sc.Digits <= 6 {
				digits[i] = sc.Digits
				continue
			}
		}
		if unknown < 0 {
			unknown = i
		}
	}
	return digits, unknown
}

// applyDateScales declares each date and time column whose digits are known
// as MySQL does (#2849): with those fractional seconds (digits, from
// answerDateDigits), and as a TIMESTAMP where MySQL types it one (a
// TIMESTAMP column, or MIN or MAX of one). applyDuckType has declared it a
// DATETIME with 6.
func applyDateScales(fields []*mysql.Field, res sqlsandbox.Result, digits []int) {
	for i, d := range digits {
		if d < 0 || i >= len(fields) {
			continue
		}
		fields[i].Decimal = uint8(d)
		if res.DateScales[i].Timestamp {
			fields[i].Type = mysql.MYSQL_TYPE_TIMESTAMP
		}
	}
}

// digitsAt is digits[i], or -1 past its end.
func digitsAt(digits []int, i int) int {
	if i < len(digits) {
		return digits[i]
	}
	return -1
}

// notFiniteRefusal is the client's error for a result holding a cell MySQL
// could not send (errNotFinite). Under read routing the ladder forwards the
// statement to MySQL instead, which answers it its own way.
func notFiniteRefusal(err error) error {
	return mysql.NewError(mysql.ER_DATA_OUT_OF_RANGE, "the copy does not send this result: "+err.Error()+
		" (NaN or an infinity, which MySQL does not hold: it raises an error or returns another value there)")
}

// spoolNotFinite reads a result file for a FLOAT or DOUBLE cell MySQL could
// not send, as freeSQLResultset refuses one in memory. A result with no such
// column is not read.
func spoolNotFinite(sp *sqlsandbox.Spool, columns []sqlsandbox.Column) error {
	var floats []int
	for c, col := range columns {
		if _, ok := floatType(col.Type); ok {
			floats = append(floats, c)
		}
	}
	if len(floats) == 0 {
		return nil
	}
	row := 0
	return sp.Each(func(cells []any) error {
		for _, c := range floats {
			if c >= len(cells) || cells[c] == nil {
				continue
			}
			single, _ := floatType(columns[c].Type)
			if _, err := floatCellText(cells[c], single, false); err != nil {
				return cellError(err, columns, c, row)
			}
		}
		row++
		return nil
	})
}

// cellError names where a cell freeSQLCell refused is: column col (of
// columns) of row row, counted from 0.
func cellError(err error, columns []sqlsandbox.Column, col, row int) error {
	name := ""
	if col < len(columns) {
		name = columns[col].Name
	}
	return fmt.Errorf("column %d (%s) of row %d: %w", col+1, name, row+1, err)
}

// freeSQLCell renders one JSON-shaped cell to the text the wire carries,
// nil staying NULL. A timestamp arrives RFC 3339 in UTC and leaves in
// MySQL's DATETIME spelling, because that is what the column is declared
// as. An INSTANT (TIMESTAMP WITH TIME ZONE: now(), a MySQL TIMESTAMP column)
// is printed in the session's zone, loc, as MySQL prints one; a zone-less
// TIMESTAMP is a wall clock and is printed as it is, whatever the zone. A
// nested value (LIST, STRUCT, MAP, JSON) is its JSON text; a boolean
// is 1 or 0, as MySQL's own BOOLEAN reads back.
//
// A FLOAT or a DOUBLE is printed as MySQL prints one (mysqlFloatText,
// mysqlDoubleText, #2829), or, when binary is set (a prepared statement's
// answer, re-encoded by encodeBinaryCell), as the exact value: MySQL sends a
// FLOAT's bytes there, and the six digits it prints would lose some. NaN and
// an infinity, which MySQL never sends, are errNotFinite.
func freeSQLCell(v any, duckType string, loc *time.Location, binary bool) (any, error) {
	return freeSQLCellDigits(v, duckType, loc, binary, -1)
}

// freeSQLCellDigits is freeSQLCell with a date and time printed with digits
// fractional seconds, as MySQL prints a column declared with them
// (DATETIME(3) holds 12:00:00.120 and prints it so, #2849); -1 prints as
// many as the value needs.
func freeSQLCellDigits(v any, duckType string, loc *time.Location, binary bool, digits int) (any, error) {
	if v != nil {
		if single, ok := floatType(duckType); ok {
			return floatCellText(v, single, binary)
		}
	}
	if v != nil && sqlsandbox.BinaryType(duckType) {
		return binaryCellBytes(v)
	}
	switch x := v.(type) {
	case nil:
		return nil, nil
	case json.Number:
		// The worker's own rendering, every digit kept. (A DECIMAL is not
		// here: it arrives as text, already carrying its scale's zeros.)
		return []byte(x.String()), nil
	case bool:
		if x {
			return []byte("1"), nil
		}
		return []byte("0"), nil
	case string:
		if isTimestampType(duckType) {
			if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
				t = t.UTC()
				if loc != nil && isInstantType(duckType) {
					t = t.In(loc)
				}
				return []byte(mysqlDateTimeText(t, digits)), nil
			}
		}
		return []byte(x), nil
	case []any, map[string]any:
		b, err := json.Marshal(x)
		if err != nil {
			return []byte(fmt.Sprint(x)), nil
		}
		return b, nil
	default:
		return []byte(fmt.Sprint(x)), nil
	}
}

// errBinaryCell: a cell of a binary column the worker sent as something
// other than base64, which only a bug does.
var errBinaryCell = errors.New("the copy sent a binary cell that is not base64")

// binaryCellBytes is freeSQLCell for a non-NULL cell of a binary column
// (sqlsandbox.BinaryType): the bytes themselves, as MySQL sends a BLOB. The
// worker sends each in base64, in every row (Session.MySQLText), because
// the bytes need not be text and its answer is JSON (#3733). No bytes at
// all is an empty value, not NULL.
func binaryCellBytes(v any) ([]byte, error) {
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("%w: it arrived as %T", errBinaryCell, v)
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBinaryCell, err)
	}
	return b, nil
}

// errNotFinite: the copy computed NaN or an infinity for a FLOAT or DOUBLE
// cell. MySQL holds neither and never sends one (it raises an error, or
// returns NULL or a finite value, for what overflows on the copy), so the
// copy's answer is not sent (#2829).
var errNotFinite = errors.New("the copy computed a value MySQL never returns")

// errFloatCell: a FLOAT or DOUBLE cell the worker sent as something that is
// not a number, which only a bug does.
var errFloatCell = errors.New("the copy sent a FLOAT or DOUBLE cell that is not a number")

// floatCellText is freeSQLCell for a non-NULL FLOAT (single) or DOUBLE cell.
// The worker sends a finite one as a JSON number, the widened double for a
// FLOAT, and NaN and the infinities as text.
func floatCellText(v any, single, binary bool) ([]byte, error) {
	var x float64
	switch n := v.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(n.String(), 64)
		if err != nil {
			return nil, fmt.Errorf("%w: a %s cell reads as no number: %q", errFloatCell, floatName(single), n)
		}
		x = f
	case float64:
		x = n
	case float32:
		x = float64(n)
	case string:
		// floatCell's spelling of what JSON cannot carry.
		return nil, fmt.Errorf("%w (%s)", errNotFinite, n)
	default:
		return nil, fmt.Errorf("%w: a %s cell arrived as %T", errFloatCell, floatName(single), v)
	}
	if math.IsInf(x, 0) || math.IsNaN(x) || (single && math.IsInf(float64(float32(x)), 0)) {
		return nil, fmt.Errorf("%w (%v)", errNotFinite, x)
	}
	switch {
	case binary:
		return []byte(exactFloatText(x, single)), nil
	case single:
		return []byte(mysqlFloatText(float32(x))), nil
	default:
		return []byte(mysqlDoubleText(x)), nil
	}
}

func floatName(single bool) string {
	if single {
		return "FLOAT"
	}
	return "DOUBLE"
}

// floatType says whether a DuckDB column type is one applyDuckType declares
// a FLOAT (single) or a DOUBLE, and which.
func floatType(duckType string) (single, ok bool) {
	base, nested := duckBaseType(duckType)
	if nested {
		return false, false
	}
	switch base {
	case "FLOAT", "REAL":
		return true, true
	case "DOUBLE":
		return false, true
	}
	return false, false
}

// mysqlDateTimeText is a date and time in MySQL's spelling, with digits
// fractional seconds, or as many as the value needs for -1. A digit past
// digits that is not zero is printed anyway: the declaration says fewer
// than the value holds, which only a declaration read wrong does (a column
// altered on the source since the snapshot whose CREATE TABLE was read),
// and dropping the digit would change the value. The declaration is left as
// read, in memory as in a file, whose header goes out before its rows are
// read: the two answers stay the same.
func mysqlDateTimeText(t time.Time, digits int) string {
	if digits < 0 {
		return t.Format("2006-01-02 15:04:05.999999")
	}
	frac := fmt.Sprintf("%06d", t.Nanosecond()/1000)
	if kept := strings.TrimRight(frac, "0"); len(kept) > digits {
		frac = kept
	} else {
		frac = frac[:digits]
	}
	if frac == "" {
		return t.Format("2006-01-02 15:04:05")
	}
	return t.Format("2006-01-02 15:04:05") + "." + frac
}

func isTimestampType(duckType string) bool {
	return strings.HasPrefix(strings.ToUpper(duckType), "TIMESTAMP")
}

// isInstantType: DuckDB's TIMESTAMP WITH TIME ZONE, under either of the names
// the driver reports it by. Every other TIMESTAMP flavour has no zone.
func isInstantType(duckType string) bool {
	switch strings.ToUpper(strings.TrimSpace(duckType)) {
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return true
	}
	return false
}

// applyDuckType sets the MySQL column type a DuckDB type maps to. Text
// columns are declared utf8mb4, never binary: a MySQL 8 client shows a
// binary-charset string column as hex, which would make every VARCHAR
// unreadable. A binary column (sqlsandbox.BinaryType: a BLOB, which is
// what the copy holds a BINARY, a VARBINARY, a BIT and a spatial column
// in, and a GEOMETRY) is a LONGBLOB in the binary character set, as MySQL declares the bytes
// it sends: a client that reads a text column cuts or converts them
// (#3733). A GEOMETRY is declared a BLOB too, not MySQL's GEOMETRY, which
// some connectors return as text in one row and bytes in the next. Numbers, dates and times keep MySQL's own convention
// (charset 63, binary flag). A HUGEINT is a DECIMAL with no fraction: it is
// what the copy's SUM of whole numbers returns, and MySQL types that SUM as
// a DECIMAL (#2806; the cell is already the number's digits). What has no
// MySQL shape (UHUGEINT, INTERVAL, UUID, ENUM) is text; nested types are
// JSON.
func applyDuckType(f *mysql.Field, duckType string) {
	base, nested := duckBaseType(duckType)
	numeric := func(t uint8, unsigned bool) {
		f.Type = t
		f.Charset = 63
		f.Flag |= mysql.BINARY_FLAG
		if unsigned {
			f.Flag |= mysql.UNSIGNED_FLAG
		}
	}
	text := func(t uint8) {
		f.Type = t
		f.Charset = 255 // utf8mb4
		f.Flag &^= mysql.BINARY_FLAG
	}
	switch {
	case nested:
		text(mysql.MYSQL_TYPE_JSON)
	case sqlsandbox.BinaryType(duckType):
		f.Type = mysql.MYSQL_TYPE_BLOB
		f.Charset = 63
		f.Flag |= mysql.BLOB_FLAG | mysql.BINARY_FLAG
		f.ColumnLength = longBlobLength
	case base == "TINYINT", base == "SMALLINT", base == "INTEGER", base == "BIGINT":
		numeric(mysql.MYSQL_TYPE_LONGLONG, false)
	case base == "UTINYINT", base == "USMALLINT", base == "UINTEGER", base == "UBIGINT":
		numeric(mysql.MYSQL_TYPE_LONGLONG, true)
	case strings.HasPrefix(base, "DECIMAL"):
		numeric(mysql.MYSQL_TYPE_NEWDECIMAL, false)
		f.Decimal = decimalScale(duckType)
	case base == "HUGEINT":
		numeric(mysql.MYSQL_TYPE_NEWDECIMAL, false)
		f.Decimal = 0
	case base == "FLOAT", base == "REAL":
		numeric(mysql.MYSQL_TYPE_FLOAT, false)
		// MySQL's decimals for a FLOAT or DOUBLE declared without digits
		// (NOT_FIXED_DEC): a client reads it as "printed as the value
		// needs", not as a fixed number of decimals (#2829).
		f.Decimal = notFixedDecimals
	case base == "DOUBLE":
		numeric(mysql.MYSQL_TYPE_DOUBLE, false)
		f.Decimal = notFixedDecimals
	case base == "BOOLEAN":
		numeric(mysql.MYSQL_TYPE_TINY, false)
	case base == "DATE":
		numeric(mysql.MYSQL_TYPE_DATE, false)
	case strings.HasPrefix(base, "TIMESTAMP"):
		numeric(mysql.MYSQL_TYPE_DATETIME, false)
		f.Decimal = 6
	case base == "TIME":
		numeric(mysql.MYSQL_TYPE_TIME, false)
	default:
		text(mysql.MYSQL_TYPE_VAR_STRING)
	}
}

// longBlobLength is the length MySQL declares a LONGBLOB (and a GEOMETRY)
// column with.
const longBlobLength = 4294967295

// notFixedDecimals is MySQL's NOT_FIXED_DEC (31), the decimals it sends for
// a FLOAT or DOUBLE column whose digits are not declared.
const notFixedDecimals = 31

// duckBaseType is a DuckDB type name upper-cased without its arguments
// (DECIMAL(10,2) is DECIMAL), and whether it is nested: a LIST or ARRAY
// (INTEGER[], VARCHAR[3]) whatever its element, a STRUCT, a MAP or JSON.
func duckBaseType(duckType string) (base string, nested bool) {
	upper := strings.ToUpper(strings.TrimSpace(duckType))
	nested = strings.HasSuffix(upper, "]") || strings.HasPrefix(upper, "STRUCT") || strings.HasPrefix(upper, "MAP") || upper == "JSON"
	base = upper
	if i := strings.IndexAny(base, "(["); i >= 0 {
		base = strings.TrimSpace(base[:i])
	}
	return base, nested
}

// decimalScale reads the scale of DECIMAL(p,s); 0 when absent.
func decimalScale(duckType string) uint8 {
	open, comma, closeP := strings.Index(duckType, "("), strings.Index(duckType, ","), strings.Index(duckType, ")")
	if open < 0 || comma < open || closeP < comma {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(duckType[comma+1 : closeP]))
	if err != nil || n < 0 || n > 255 {
		return 0
	}
	return uint8(n)
}

// recordFreeSQL reports one served free-SQL statement on the audit seam:
// raw row data left the copy, and the statement is the reader's own text,
// which is what an auditor needs to know what was asked. Success path only,
// after the resultset is built, same contract as auditTimeTravel.
func (h *Handler) recordFreeSQL(statement, schema string, res sqlsandbox.Result, routeReason string) {
	if !ext.Auditing() {
		return
	}
	actor := h.actor
	if actor == "" {
		actor = unboundActor
	}
	detail := map[string]string{
		"sql":       statement,
		"rows":      strconv.Itoa(resultRows(res)),
		"truncated": strconv.FormatBool(res.Truncated),
	}
	if res.TruncatedCells > 0 {
		detail["truncated_cells"] = strconv.Itoa(res.TruncatedCells)
	}
	if routeReason != "" {
		// Under read routing (#2038): the copy took this statement, and why.
		detail["route"] = "copy"
		detail["route_reason"] = routeReason
	}
	if schema != "" {
		detail["schema"] = schema
	}
	if res.Note != "" {
		// The rows came from an earlier copy than the newest (#2210).
		detail["note"] = res.Note
	}
	ctx := context.Background()
	if h.baseCtx != nil {
		ctx = context.WithoutCancel(h.baseCtx)
	}
	ext.Record(ctx, ext.AuditEvent{
		Surface: "shim",
		Action:  "sql.run",
		Actor:   actor,
		Detail:  detail,
	})
}

// resultRows is how many rows the copy answered: those in memory, or those
// in its file.
func resultRows(res sqlsandbox.Result) int {
	if res.Spool != nil {
		return int(res.Spool.Rows())
	}
	return len(res.Rows)
}

// binaryTypes declares text each column of fields whose type a cell of the
// file does not encode under, as binaryResultset does for rows in memory.
// A column already carried as text is not looked at, and with none left to
// look at the file is not read.
func (sp *spooledAnswer) binaryTypes(fields []*mysql.Field) error {
	check := make([]bool, len(fields))
	someTyped := false
	for c, f := range fields {
		check[c] = !isLenEncType(f.Type)
		someTyped = someTyped || check[c]
	}
	if !someTyped {
		return nil
	}
	if len(fields) != len(sp.columns) {
		return fmt.Errorf("%d columns in the header for %d in the result", len(fields), len(sp.columns))
	}
	row := 0
	return sp.spool.Each(func(cells []any) error {
		defer func() { row++ }()
		if len(cells) != len(fields) {
			return fmt.Errorf("a row of the result file has %d cells for %d columns", len(cells), len(fields))
		}
		for c, cell := range cells {
			if !check[c] || cell == nil {
				continue
			}
			v, err := freeSQLCell(cell, sp.columns[c].Type, sp.loc, true)
			if err != nil {
				return cellError(err, sp.columns, c, row)
			}
			text, _ := v.([]byte)
			if _, ok := encodeBinaryCell(fields[c], text); !ok {
				asBinaryText(fields[c])
				check[c] = false
			}
		}
		return nil
	})
}

package sqlsandbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// IsWorkerProcess reports whether this process was started as a worker by a
// Runner (the marker is in the environment). The console's hidden command is
// selected by argument; the package's own test binary uses this.
func IsWorkerProcess() bool { return os.Getenv(workerEnv) == "1" }

// WorkerMain is the child's whole life: open its DuckDB, read a job from
// stdin, run it, write its result to stdout, and exit, or, for a job that says
// more follow (#2084), do it again. The exit code is 0 whenever every result
// (including a structured error) was written; anything else is a protocol
// failure the parent reports as a WorkerError with stderr attached.
//
// DuckDB is opened BEFORE the job is read (#2236), so a worker started ahead
// of its statement has that part done when the statement arrives. Nothing
// about a job is known then and nothing of one is applied: the threads, the
// memory limit, the spill directory and the directories it may read are all
// set from the job, in runJobOn.
//
// A worker that serves many statements opens a NEW DuckDB for each one and
// closes it when the statement ends. The lock a statement runs under cannot
// be undone (lock_configuration), and a locked instance keeps its memory
// limit, its threads, its directories and its time zone, and shows the next
// connection the views, temporary tables and variables of the last. So what
// is kept from one statement to the next is the process, with the engine's
// code loaded, and nothing a statement made.
func WorkerMain(stdin io.Reader, stdout, stderr io.Writer) int {
	// First thing: on Linux, be the kernel's first choice if memory runs
	// out on the host, ahead of the console that is also the capture plane.
	lowerOOMPriority(stderr)
	// Memory samples while each statement runs, when asked for (memlog.go).
	var why string
	if workerMemLogDir, why = memLogDir(os.Getenv(WorkerMemoryLogEnv)); why != "" {
		fmt.Fprintf(stderr, "sql worker: %s\n", why)
	}
	dec := json.NewDecoder(stdin)
	enc := json.NewEncoder(stdout)
	for {
		more, code := serveJob(dec, enc, stderr)
		if !more {
			return code
		}
	}
}

// errViewsRefused is what the worker's question gets when the parent has no
// views script for the statement: the statement ends there, and the worker is
// still fit for another.
var errViewsRefused = errors.New("the parent has no views for the statement")

// serveJob opens a DuckDB, reads one job and answers it. more says another
// job follows on the same pipe; otherwise code is the exit status.
func serveJob(dec *json.Decoder, enc *json.Encoder, stderr io.Writer) (more bool, code int) {
	sess := openSession(stderr)
	// For a worker that stays, closed before the result is written, not
	// after: once the parent has the result nothing of the statement is
	// left, in memory or in its spill directory, which the parent removes
	// then. A worker that serves one job writes its result first, as it
	// always did, so a DuckDB that fails to close cannot cost the statement
	// an answer it already had; its parent waits for the exit either way.
	closed := false
	closeSession := func() {
		if !closed {
			closed = true
			sess.close()
		}
	}
	defer closeSession()
	var job wireJob
	if err := dec.Decode(&job); err != nil {
		if errors.Is(err, io.EOF) {
			// Stdin closed with no job: a worker its parent stopped, or
			// whose parent is gone. Not a failure.
			return false, 0
		}
		fmt.Fprintf(stderr, "sql worker: read job: %v\n", err)
		return false, 2
	}
	// The parent kills this process at its deadline. If the parent is gone
	// (crashed, OOM-killed) nobody will, so the child stops on its own a
	// little after: the query is not worth 2 threads and 2 GB for hours. The
	// deadline is the statement's: it is called off with the result, so a
	// worker that waits for its next statement is not stopped by the last.
	if job.TimeoutNS > 0 {
		stop := time.AfterFunc(time.Duration(job.TimeoutNS)+selfDeadlineGrace, func() {
			fmt.Fprintln(stderr, "sql worker: past its deadline with no parent kill; exiting")
			os.Exit(selfDeadlineExit)
		})
		defer stop.Stop()
	}
	// The views a statement needs (#2029): the worker says what the statement
	// names, on stdout ahead of the result, and the parent answers on stdin
	// with the script to install.
	ask := func(refs Refs) (string, error) {
		if err := enc.Encode(wireResult{Ask: &refs}); err != nil {
			return "", fmt.Errorf("send the statement's names: %w", err)
		}
		var v wireViews
		if err := dec.Decode(&v); err != nil {
			return "", fmt.Errorf("read the views script: %w", err)
		}
		if v.Refused {
			return "", errViewsRefused
		}
		return v.ViewsSQL, nil
	}
	res := runJobOn(sess, job, ask, stderr)
	if job.More {
		closeSession()
		// What this process still holds with no statement in it: the parent
		// replaces a worker that holds too much.
		res.ResidentBytes = residentBytes()
	}
	if err := enc.Encode(res); err != nil {
		fmt.Fprintf(stderr, "sql worker: write result: %v\n", err)
		return false, 2
	}
	return job.More, 0
}

// selfDeadlineGrace is how long past the parent's timeout the child waits for
// the parent's kill before exiting on its own; selfDeadlineExit is its exit
// status then. Only an orphan ever reaches it: a live parent kills the
// process group at the timeout itself.
const (
	selfDeadlineGrace = 2 * time.Second
	selfDeadlineExit  = 3
)

// session is the worker's in-memory DuckDB and its one connection, opened
// before the job is known. A failure to open is kept, not returned: the
// worker still reads its job and answers it with that failure, so the parent
// gets a typed answer either way.
type session struct {
	db     *sql.DB
	conn   *sql.Conn
	openNS int64
	err    error
	// connect opens another connection to the same database, for the
	// memory samples; set only when they are on (workerMemLogDir).
	connect func(context.Context) (driver.Conn, error)
	sampler *memSampler
}

// workerMemLogDir is where this worker writes its memory samples, "" when
// they are off. Set once, by WorkerMain.
var workerMemLogDir string

// startSampling starts the memory samples of the session, when they are on
// and the session opened.
func (s *session) startSampling(stderr io.Writer) {
	if s.connect == nil || s.sampler != nil {
		return
	}
	s.sampler = startMemSampler(workerMemLogDir, s.connect, stderr)
}

// openSession opens the DuckDB a job will run on. It never panics out: a
// panic becomes the session's error, with the stack on stderr.
func openSession(stderr io.Writer) (s *session) {
	s = &session{}
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(stderr, "sql worker: panic: %v\n%s", r, debug.Stack())
			s.err = fmt.Errorf("sql worker panicked: %v", r)
		}
		s.openNS = int64(time.Since(start))
	}()
	var db *sql.DB
	if workerMemLogDir == "" {
		var err error
		if db, err = sql.Open("duckdb", ""); err != nil {
			s.err = fmt.Errorf("open DuckDB: %v", err)
			return s
		}
	} else {
		// The same database as sql.Open opens, through its connector, which
		// the memory samples open their own connection on.
		connector, err := duckdb.NewConnector("", nil)
		if err != nil {
			s.err = fmt.Errorf("open DuckDB: %v", err)
			return s
		}
		db = sql.OpenDB(connector)
		s.connect = connector.Connect
	}
	s.db = db
	// ONE connection for everything. DuckDB scopes some settings (TimeZone)
	// and every SET VARIABLE to the connection, and the views script uses
	// both; a pooled second connection would not see them.
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(context.Background())
	if err != nil {
		s.err = fmt.Errorf("open DuckDB connection: %v", err)
		return s
	}
	s.conn = conn
	// Paid here so a worker started ahead of its statement has it done: the
	// settings every job gets, and one parse, which is what first loads the
	// statement parser. The job's lockdown runs them all again, so nothing
	// depends on this having worked, and a failure here is the job's to
	// report, in its own words.
	for _, stmt := range fixedSettings {
		if _, err := conn.ExecContext(context.Background(), stmt); err != nil {
			fmt.Fprintf(stderr, "sql worker: ahead of the job, %s: %v\n", stmt, err)
			break
		}
	}
	var parsed string
	if err := conn.QueryRowContext(context.Background(), "SELECT json_serialize_sql('SELECT 1')::VARCHAR").Scan(&parsed); err != nil {
		fmt.Fprintf(stderr, "sql worker: ahead of the job, the parser: %v\n", err)
	}
	return s
}

func (s *session) close() {
	// The samples first: their connection is closed before the database.
	s.sampler.stop()
	if s.conn != nil {
		_ = s.conn.Close()
	}
	if s.db != nil {
		_ = s.db.Close()
	}
}

// runJob opens a session and runs job on it.
func runJob(job wireJob, ask func(Refs) (string, error), stderr io.Writer) wireResult {
	sess := openSession(stderr)
	defer sess.close()
	return runJobOn(sess, job, ask, stderr)
}

// runJobOn never panics out: a panic anywhere below becomes a session error
// with the stack on stderr, so the parent gets a typed answer.
func runJobOn(sess *session, job wireJob, ask func(Refs) (string, error), stderr io.Writer) (res wireResult) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(stderr, "sql worker: panic: %v\n%s", r, debug.Stack())
			res = wireResult{Error: &wireError{Kind: errSession, Message: fmt.Sprintf("sql worker panicked: %v", r)}}
		}
	}()
	// The order the join check chose travels with an engine error too, so
	// the parent does not run the same plan again (oomretry.go).
	ranOrder, ranTables := "", ""
	ranImplied, ranSemijoin, ranSemijoinNote := 0, 0, ""
	// Why the statement ran without the spatial extension it asked for
	// (spatial.go), with whatever it ended in.
	spatialNote := ""
	defer func() {
		res.SpatialNote = spatialNote
		if ranOrder != "" && res.Error != nil && res.Error.Kind == errQuery {
			res.JoinOrder, res.JoinOrderTables = ranOrder, ranTables
		}
		// And the filters added to the text that failed (orimplied.go),
		// so the parent can say the text was not the client's.
		if res.Error != nil && res.Error.Kind == errQuery && ranImplied > 0 {
			res.ImpliedInFilters = ranImplied
		}
		// The semijoin filters (semijoin.go) with any error: the count, so
		// the parent can say the text was not the client's, and the note of
		// a step that did not work, which the parent logs.
		if res.Error != nil && ranSemijoin > 0 {
			res.SemijoinFilters = ranSemijoin
		}
		if res.Error != nil && res.SemijoinFiltersNote == "" {
			res.SemijoinFiltersNote = ranSemijoinNote
		}
	}()
	if sess.err != nil {
		return sessionErr("%v", sess.err)
	}
	ctx := context.Background()
	conn := sess.conn
	res.OpenNS = sess.openNS
	phase := time.Now()
	mark := func(dst *int64) {
		now := time.Now()
		*dst = int64(now.Sub(phase))
		phase = now
	}

	stmt, reason := parseStatement(ctx, conn, job.SQL, job.NoFileReaders)
	if reason != "" {
		return wireResult{Error: &wireError{Kind: errRefused, Message: reason}}
	}

	// Caps first, so the views install already runs under them.
	caps := duckdbutil.Tuning{Threads: job.Threads, MemoryLimit: job.MemoryLimit}
	for _, stmt := range caps.Statements() {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return sessionErr("%s: %v", stmt, err)
		}
	}
	// The memory samples, when on: from here, so every one is taken under
	// the job's own memory limit, and none while the worker waits for a job.
	sess.startSampling(stderr)
	// The joins in the order written (Session.KeepJoinOrder). The database
	// is the job's own (serveJob opens a new one per job), so the next
	// statement plans its joins as always. With the common_subplan
	// optimizer off for the PostgreSQL port (Session.SkipCommonSubplan) in
	// the same list: a SET replaces the whole list, so both are written by
	// disabledOptimizersSQL, here and in the join check below (checkJoins),
	// and another optimizer turned off later is added there.
	if stmt := disabledOptimizersSQL(job.KeepJoinOrder, job.SkipCommonSubplan); stmt != "" {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return sessionErr("%s: %v", stmt, err)
		}
	}
	// The spatial extension, for a statement that calls an ST_ function
	// (#3710, spatial.go): its file comes in the job from the parent
	// (childEnv drops the variable that names its folder). Before the
	// restrictions; a failure leaves the statement the engine's own
	// functions and travels with its answer.
	var spatialRefusal string
	if spatialNote, spatialRefusal = loadSpatial(ctx, conn, job, stmt); spatialRefusal != "" {
		return wireResult{Error: &wireError{Kind: errRefused, Message: spatialRefusal}}
	}
	// Then the restrictions, then the views, then the lock. The views are
	// installed AFTER external access is restricted so an installed view can
	// only ever reach the copy directories, and BEFORE the lock because the
	// script sets the session time zone.
	lock := lockdownStatements(job.CopyDirs, spillSpec{Dir: job.SpillDir, MaxBytes: job.SpillMaxBytes})
	restrict, lockLast := lock[:len(lock)-1], lock[len(lock)-1]
	for _, stmt := range restrict {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return sessionErr("%s: %v", stmt, err)
		}
	}
	// PostgreSQL's rules for the copy of a PostgreSQL source, over the fixed
	// ones: before the views, whose text is read under them too, and before
	// the lock like every other SET.
	if job.PostgresRules {
		for _, stmt := range postgresSettings {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return sessionErr("%s: %v", stmt, err)
			}
		}
	}
	mark(&res.LockdownNS)
	viewsSQL := job.ViewsSQL
	if job.AskViews {
		var err error
		if viewsSQL, err = ask(collectRefs(stmt)); err != nil {
			return sessionErr("%v", err)
		}
	}
	// The checks that end the script (DeclineSQL, #2533) run after the
	// views, as the statement's own work: their failure is the statement's.
	viewsSQL, checks, _ := strings.Cut(viewsSQL, declineMarker)
	if strings.TrimSpace(viewsSQL) != "" {
		if _, err := conn.ExecContext(ctx, viewsSQL); err != nil {
			return sessionErr("install the copy's views: %v", err)
		}
	}
	if strings.TrimSpace(checks) != "" {
		if _, err := conn.ExecContext(ctx, checks); err != nil {
			// Marked as the checks' (#3643): the parent remembers a decline
			// by the check that raised it, never by text a statement can write.
			return wireResult{Error: &wireError{Kind: errQuery, Message: err.Error()}, CheckFailed: true}
		}
	}
	// A settings name qualified with a schema of the copy is the copy's
	// only if that schema has it, which is known now that the views are in
	// (#3096); the others were refused with the parse.
	switch reason, err := copyOwnSettingsName(ctx, conn, settingsCatalogRefs(stmt)); {
	case err != nil:
		return sessionErr("%v", err)
	case reason != "":
		return wireResult{Error: &wireError{Kind: errRefused, Message: reason}}
	}
	// The port's USE, before the lock like every other SET. A schema the
	// views did not create (a default seeded from the source DSN, a typo in
	// -D) is NOT applied: SET search_path refuses it, and refusing every
	// statement on the connection would take down SHOW DATABASES, the one
	// statement that shows the way out. The default stays, and a name that
	// then fails to resolve carries the hint.
	//
	// The path is set to the name as the CATALOG spells it, found by the
	// rule DuckDB itself resolves names by (catalogSchema), so the probe and
	// the SET cannot disagree; and if the SET is refused all the same, that
	// is one more schema that was not applied, not a failed session.
	missingSchema := ""
	if job.Schema != "" {
		name, ok := catalogSchema(ctx, conn, job.Schema)
		if ok {
			if _, err := conn.ExecContext(ctx, "SET search_path = "+searchPathLiteral(name)); err != nil {
				fmt.Fprintf(stderr, "sql worker: USE %q was not applied: SET search_path: %v\n", job.Schema, err)
				ok = false
			}
		}
		if !ok {
			missingSchema = job.Schema
		}
	}
	// MySQL's UNIX_TIMESTAMP and FROM_UNIXTIME (#2493), which DuckDB does not
	// have, as macros on this connection. Before the lock with the rest of the
	// session's setup.
	if _, err := conn.ExecContext(ctx, unixTimeMacros); err != nil {
		return sessionErr("define UNIX_TIMESTAMP and FROM_UNIXTIME: %v", err)
	}
	// And MySQL's NOW(), CURDATE(), UTC_TIMESTAMP() and UTC_DATE() for a
	// client that writes MySQL (#2611), which replace DuckDB's now().
	if job.MySQLClock {
		if _, err := conn.ExecContext(ctx, nowMacros); err != nil {
			return sessionErr("define NOW, CURDATE, UTC_TIMESTAMP and UTC_DATE: %v", err)
		}
		// MySQL's DATE_SUB, which the routing port writes as this macro.
		if _, err := conn.ExecContext(ctx, dateSubMacro); err != nil {
			return sessionErr("define DATE_SUB: %v", err)
		}
		if _, err := conn.ExecContext(ctx, timestampDiffMacros); err != nil {
			return sessionErr("define TIMESTAMPDIFF: %v", err)
		}
		// And the division of whole numbers and DECIMALs, as MySQL divides
		// them: a DECIMAL, not a DOUBLE. And AVG, of whole numbers (#2920)
		// and of DECIMALs (#3388) exact, with one of the division's macros.
		// Each only for a statement that calls one: they take some
		// milliseconds to define (#3406).
		avg := strings.Contains(job.SQL, "_bintrail_avg")
		if avg || strings.Contains(job.SQL, "_bintrail_div") {
			if _, err := conn.ExecContext(ctx, divMacros); err != nil {
				return sessionErr("define the division: %v", err)
			}
		}
		if avg {
			if _, err := conn.ExecContext(ctx, avgMacros); err != nil {
				return sessionErr("define AVG: %v", err)
			}
			// And ROUND of an AVG, rounded once, as MySQL rounds it (#3515).
			if avgRoundCall.MatchString(job.SQL) {
				if _, err := conn.ExecContext(ctx, avgRoundMacros); err != nil {
					return sessionErr("define ROUND of AVG: %v", err)
				}
			}
		}
		// And the spatial calls the routing port writes as macros (#3711).
		if job.MySQLSpatial {
			if _, err := conn.ExecContext(ctx, spatialMacros); err != nil {
				return sessionErr("define the spatial functions: %v", err)
			}
			if strings.Contains(job.SQL, "_bintrail_st_distance_sphere(") {
				if err := defineSphere(ctx, conn, spherePairs()); err != nil {
					return sessionErr("define ST_Distance_Sphere: %v", err)
				}
			}
			if strings.Contains(job.SQL, "_bintrail_st_distance_4326(") {
				if err := defineEllipsoid(ctx, conn, ellipsoidPairs()); err != nil {
					return sessionErr("define ST_Distance: %v", err)
				}
			}
			if wantsSpatial(job, stmt) && spatialNote == "" {
				if _, err := conn.ExecContext(ctx, spatialPredicateMacros); err != nil {
					return sessionErr("define the spatial predicates: %v", err)
				}
			}
		}
		// And DATE_ADD, and d + INTERVAL n unit (#2800).
		if _, err := conn.ExecContext(ctx, dateAddMacro); err != nil {
			return sessionErr("define DATE_ADD: %v", err)
		}
	}
	// PostgreSQL's ROUND and FLOOR of a numeric division and ROUND of a
	// numeric AVG, which the PostgreSQL port writes as these macros.
	if job.PostgresRules {
		if _, err := conn.ExecContext(ctx, pgRoundMacros); err != nil {
			return sessionErr("define PostgreSQL's ROUND: %v", err)
		}
	}
	// The client's time zone (the port's SET time_zone), after the views
	// script, which pins UTC, and before the lock, after which no SET runs. A
	// zone the engine does not know refuses the statement by name: running it
	// under UTC instead would be the silent wrong answer this exists to end.
	if job.TimeZone != "" {
		if _, err := conn.ExecContext(ctx, "SET TimeZone = '"+strings.ReplaceAll(job.TimeZone, "'", "''")+"'"); err != nil {
			return wireResult{Error: &wireError{Kind: errRefused, Message: fmt.Sprintf(
				"the session time zone %q (SET time_zone) cannot be applied on the copy: %v", job.TimeZone, firstLine(err.Error()))}}
		}
	}
	// The join check (joinguard.go, Session.JoinNDV): the statement's plan in
	// this session, its views and settings in place, and before the lock,
	// because running it in the order written is a SET. When the order
	// written was asked for already, only that order is checked
	// (checkJoinsWritten): there is no other to move to.
	// The text that runs: the statement's own, or the join check's in a
	// connected order of its tables (joinconnected.go). Everything else of
	// the job (its parse, the column names, the select limit) is the
	// statement's own, which that text keeps.
	runSQL := job.SQL
	// The filters the statement's ORs imply (orimplied.go), on the text
	// that runs. Under the join check they are added first, so the plan it
	// judges is the plan that runs: the check may leave the copy's own
	// order on, and a filter added after it could move that order.
	// Otherwise they are added after the join order by shape picks the
	// order, from the statement's own shape (below).
	impliedIn := func() {
		got := impliedInFilters(ctx, conn, runSQL)
		runSQL = got.text
		res.ImpliedInFilters, res.ImpliedInFiltersNote = got.added, got.note
		ranImplied = got.added
	}
	if job.JoinNDV != nil {
		if job.ImpliedInFilters {
			impliedIn()
		}
		var check joinCheck
		if job.KeepJoinOrder {
			check = checkJoinsWritten(ctx, conn, runSQL, job.JoinNDV)
		} else {
			check = checkJoins(ctx, conn, runSQL, job.JoinNDV, job.SkipCommonSubplan, job.TryConnectedJoinOrder)
		}
		switch {
		case check.err != nil:
			return wireResult{Error: &wireError{Kind: errQuery, Message: "the join check did not finish: " + check.err.Error()}}
		case check.refusal != "":
			// Why the connected order was not used, for the parent's log.
			return wireResult{Error: &wireError{Kind: errJoinTooBig, Message: check.refusal},
				ConnectedOrderNote: check.connectedNote.why, ConnectedOrderFailed: check.connectedNote.failed}
		case check.connected != nil:
			runSQL = check.connected.text
			res.JoinOrder, res.JoinOrderTables = joinOrderConnected, strings.Join(check.connected.order, ", ")
			ranOrder, ranTables = joinOrderConnected, res.JoinOrderTables
			// The order written's line, so the parent does not run it again
			// in another order after the kernel stops it (oomretry.go).
			// Before the semijoin step below too: a worker stopped there must
			// not be retried in the order written, which the check refused.
			fmt.Fprintln(stderr, joinOrderConnectedLine+res.JoinOrderTables)
		case check.written:
			res.JoinOrder = joinOrderWritten
			ranOrder = joinOrderWritten
			// Said on stderr too, before the statement runs: a worker the
			// kernel stops leaves no answer, and the parent reads this line
			// to know which order it ran in (oomretry.go).
			fmt.Fprintln(stderr, joinOrderWrittenLine)
		case check.skipped != "":
			res.JoinCheckSkipped = check.skipped
		}
		// The filters the statement's joins with filtered small tables
		// imply (semijoin.go), once the order is picked: in the order
		// written when the check put it in place or the statement asked
		// for it (KeepJoinOrder: a shape the port remembers ran out of
		// memory or was slow in the copy's order), in the copy's own order
		// otherwise. Not when the check could not be made: the new plan
		// could not be judged either.
		if job.ImpliedInFilters && check.skipped == "" {
			sj := checkSemijoins(ctx, conn, runSQL, job.JoinNDV, check.written || job.KeepJoinOrder, job.SkipCommonSubplan)
			if sj.err != nil {
				return sessionErr("%s: %v", disabledOptimizersSQL(true, job.SkipCommonSubplan), sj.err)
			}
			runSQL = sj.text
			res.SemijoinFilters, res.SemijoinFiltersNote, res.SemijoinFiltersLeftOut = sj.added, sj.note, sj.leftOut
			ranSemijoin, ranSemijoinNote = sj.added, sj.note
		}
	} else if job.JoinOrderByShape && !job.KeepJoinOrder {
		// The join order by shape (shapeorder.go, Session.JoinOrderByShape),
		// when neither the client (KeepJoinOrder) nor the join check above
		// picks the order. Picked with the copy's own optimizers in place,
		// then the reordering turned off for the order picked.
		pick := pickShapeOrder(ctx, conn, job.SQL)
		if pick.order == JoinOrderByShapeWritten || pick.order == JoinOrderByShapeConnected {
			if _, err := conn.ExecContext(ctx, disabledOptimizersSQL(true, job.SkipCommonSubplan)); err != nil {
				// A SET's error, which holds no row's value: the parent logs
				// it as a warning.
				pick = shapeOrder{order: JoinOrderByShapeFailed, note: "the copy's join reordering could not be turned off: " + firstLine(err.Error())}
			}
		}
		switch pick.order {
		case JoinOrderByShapeWritten:
			res.JoinOrderByShape = JoinOrderByShapeWritten
			ranOrder = joinOrderWritten
			// As the join check says it: a worker the kernel stops leaves
			// no answer, and the parent reads this line (oomretry.go).
			fmt.Fprintln(stderr, joinOrderWrittenLine)
		case JoinOrderByShapeConnected:
			runSQL = pick.text
			res.JoinOrderByShape, res.JoinOrderTables = JoinOrderByShapeConnected, strings.Join(pick.tables, ", ")
			ranOrder, ranTables = joinOrderConnected, res.JoinOrderTables
			fmt.Fprintln(stderr, joinOrderConnectedLine+res.JoinOrderTables)
		case JoinOrderByShapeFailed:
			res.JoinOrderByShape, res.JoinOrderByShapeNote = JoinOrderByShapeFailed, pick.note
		default:
			res.JoinOrderByShapeNote = pick.note
		}
	}
	// Without the join check, after the order is picked: an OR at the top
	// of WHERE keeps a statement out of the join order by shape, and the
	// AND the filter makes there must not bring it in (CH-benCHmark Q19
	// was measured in the copy's own order).
	if job.ImpliedInFilters && job.JoinNDV == nil {
		impliedIn()
	}
	if _, err := conn.ExecContext(ctx, lockLast); err != nil {
		return sessionErr("%s: %v", lockLast, err)
	}
	mark(&res.ViewsNS)

	// The client's sql_select_limit: the cut it asked for, when the statement
	// is a SELECT with no LIMIT of its own and the limit is within the cap.
	rowLimit, askedFor := job.MaxRows, false
	if job.SelectLimit > 0 {
		applies, known := selectLimitApplies(stmt)
		if !known {
			return wireResult{Error: &wireError{Kind: errRefused, Message: "sql_select_limit is set on this connection and " +
				"cannot be applied to a statement of this shape; give the statement its own LIMIT, or SET sql_select_limit = DEFAULT"}}
		}
		if applies && job.SelectLimit <= job.MaxRows {
			rowLimit, askedFor = job.SelectLimit, true
		}
	}

	start := time.Now()
	rows, err := conn.QueryContext(ctx, runSQL)
	if err != nil {
		msg := err.Error()
		if missingSchema != "" && strings.Contains(msg, "does not exist") {
			msg += fmt.Sprintf("; the current database %q is not in the copy, so unqualified names resolve in main: "+
				"SHOW DATABASES lists the schemas that are, USE one of them", missingSchema)
		}
		// No database at all (#3514): a table named without one was looked up
		// in main, where the copy's tables are not. MySQL answers that with
		// "No database selected", which the MySQL port says from this mark.
		// The text stays the copy's for every other reader.
		noDB := job.Schema == "" && !job.PostgresRules && noDatabaseTable(msg, tableRefs(stmt))
		return wireResult{Error: &wireError{Kind: errQuery, Message: msg}, NoDatabase: noDB}
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return wireResult{Error: &wireError{Kind: errQuery, Message: err.Error()}}
	}
	res.Columns = make([]Column, len(types))
	typeNames := make([]string, len(types))
	// PostgreSQL's names for the columns the statement did not name
	// (Session.PostgresNames), from the parse above: no second parse.
	var pgNames []string
	if job.PostgresNames {
		pgNames = postgresColumnNames(stmt, len(types))
	}
	for i, ct := range types {
		typeNames[i] = ct.DatabaseTypeName()
		name := ct.Name()
		if pgNames != nil && pgNames[i] != "" {
			name = pgNames[i]
		}
		res.Columns[i] = Column{Name: name, Type: typeNames[i]}
	}
	// The cut by cells (Session.MaxCells): a narrower cap than the rows' for
	// a wide result, never under the floor. A client's own sql_select_limit
	// under it stays the cut it asked for.
	cutByCells := false
	if job.MaxCells > 0 && len(types) > 0 {
		if byCells := max(job.MaxCells/len(types), job.CellsFloorRows); byCells < rowLimit {
			rowLimit, askedFor, cutByCells = byCells, false, true
		}
	}
	res.Rows = [][]any{}
	rd := renderer{base64Binary: job.BinaryBase64}
	var bytesSoFar int64
	// sp is the file the rows go to once they pass MaxResultBytes, when the
	// job gave a folder for it (wireJob.SpoolDir); nil while they are held.
	var sp *spoolWriter
	defer func() {
		if sp != nil {
			sp.abandon()
		}
	}()
	tooLarge := func(limit, n int64) wireResult {
		return wireResult{Error: &wireError{Kind: errTooLarge,
			Message: fmt.Sprintf("the result passed %d bytes at row %d", limit, n)}}
	}
	spoolFailed := func(err error) wireResult {
		return wireResult{Error: &wireError{Kind: errSpool, Message: "the result file: " + err.Error()}}
	}
	var n int64 // rows taken so far, held or written
	for rows.Next() {
		if n == int64(rowLimit) {
			// One past the limit: the result was cut. Do not keep it. A cut
			// at the client's own sql_select_limit is what it asked for, not
			// a truncation.
			res.Truncated = !askedFor
			res.CutByCells = cutByCells
			break
		}
		raw := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return wireResult{Error: &wireError{Kind: errQuery, Message: err.Error()}}
		}
		row := make([]any, len(raw))
		for i, v := range raw {
			row[i] = rd.column(v, typeNames[i])
		}
		n++
		// Count the result as it grows, in the bytes the parent will read,
		// and stop before building one it would refuse anyway; or, with a
		// folder for it, go on in a file.
		if job.MaxResultBytes > 0 {
			enc, err := json.Marshal(row)
			if err != nil {
				return wireResult{Error: &wireError{Kind: errQuery, Message: "encode row: " + err.Error()}}
			}
			if sp != nil {
				ok, err := sp.write(enc)
				if err != nil {
					return spoolFailed(err)
				}
				if !ok {
					return tooLarge(job.SpoolMaxBytes, n)
				}
				continue
			}
			bytesSoFar += int64(len(enc)) + 2
			if bytesSoFar > job.MaxResultBytes {
				if job.SpoolDir == "" || job.SpoolMaxBytes <= 0 {
					return tooLarge(job.MaxResultBytes, n)
				}
				if sp, err = createSpool(job.SpoolDir, job.SpoolMaxBytes); err != nil {
					return spoolFailed(err)
				}
				// The rows held so far go first, then this one, in order.
				for _, held := range append(res.Rows, row) {
					henc, err := json.Marshal(held)
					if err != nil {
						return wireResult{Error: &wireError{Kind: errQuery, Message: "encode row: " + err.Error()}}
					}
					ok, err := sp.write(henc)
					if err != nil {
						return spoolFailed(err)
					}
					if !ok {
						return tooLarge(job.SpoolMaxBytes, n)
					}
				}
				res.Rows = nil
				continue
			}
		}
		res.Rows = append(res.Rows, row)
	}
	res.TruncatedCells = rd.truncated
	res.TruncatedBinary = rd.binaryCut
	if err := rows.Err(); err != nil {
		return wireResult{Error: &wireError{Kind: errQuery, Message: err.Error()}}
	}
	if sp != nil {
		if err := sp.finish(); err != nil {
			return spoolFailed(err)
		}
		res.Spooled, res.SpoolRows = true, sp.rows
		sp = nil
	}
	res.ElapsedNS = int64(time.Since(start))
	return res
}

// selectLimitApplies reports whether MySQL's sql_select_limit governs the
// parsed statement: a SELECT (or a set operation) with no LIMIT of its own at
// the top level. A LIMIT there takes precedence, as on MySQL, an OFFSET alone
// does not count as one, and SHOW, DESCRIBE and SUMMARIZE (a SELECT over a
// SHOW_REF in DuckDB's tree) are not SELECTs on MySQL. known is false for a
// tree this cannot read: the caller refuses instead of guessing, because both
// guesses are silent (a cut below the statement's own LIMIT, or more rows
// than the client's limit).
func selectLimitApplies(stmt any) (applies, known bool) {
	top, _ := stmt.(map[string]any)
	node, _ := top["node"].(map[string]any)
	switch node["type"] {
	case "SELECT_NODE":
		if from, _ := node["from_table"].(map[string]any); from["type"] == "SHOW_REF" {
			return false, true
		}
	case "SET_OPERATION_NODE":
	default:
		return false, false
	}
	mods, ok := node["modifiers"].([]any)
	if !ok && node["modifiers"] != nil {
		return false, false
	}
	for _, m := range mods {
		mod, ok := m.(map[string]any)
		if !ok {
			return false, false
		}
		switch mod["type"] {
		case "LIMIT_PERCENT_MODIFIER":
			return false, true
		case "LIMIT_MODIFIER":
			if mod["limit"] != nil {
				return false, true
			}
		}
	}
	return true, true
}

// firstLine keeps an engine message's first line: DuckDB appends a list of
// candidates on the following ones.
func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[:i])
	}
	return s
}

func sessionErr(format string, args ...any) wireResult {
	return wireResult{Error: &wireError{Kind: errSession, Message: fmt.Sprintf(format, args...)}}
}

// sandboxSettings are the DuckDB settings the lock-down sets, verified to
// exist on DuckDB v1.4.5 and v1.5.6 (TestSandboxSettingsExistInPinnedEngine keeps that
// true across engine bumps). allowed_paths (single files) also exists there
// and is not needed: the copy is whole directories.
var sandboxSettings = []string{
	"allocator_bulk_deallocation_flush_threshold",
	"default_collation",
	"default_null_order",
	"ieee_floating_point_ops",
	"allowed_directories",
	"enable_external_access",
	"autoinstall_known_extensions",
	"autoload_known_extensions",
	"temp_directory",
	"max_temp_directory_size",
	"lock_configuration",
}

// spillSpec is where a worker may spill past its memory limit (#2210): Dir is
// the private directory the parent made for this statement, MaxBytes what it
// may hold. A zero spec is no spill.
type spillSpec struct {
	Dir      string
	MaxBytes int64
}

// lockdownStatements is the session lock-down, in order, lock LAST. What
// each one does, as observed on DuckDB v1.4.5:
//
//   - autoinstall_known_extensions / autoload_known_extensions = false,
//     FIRST: a function or a collation that lives in a not-yet-loaded
//     extension does not trigger a download or a load; it is simply not
//     there. First, so that nothing set after them can reach for the network
//     on an air-gapped host: a collation or function an engine lacks fails
//     by name instead.
//   - default_collation = 'nocase' and default_null_order =
//     'nulls_first_on_asc_last_on_desc': MySQL semantics, as far as a
//     built-in collation goes, for the two things no statement-level check
//     can catch (#2038). MySQL's default collation (utf8mb4_0900_ai_ci)
//     treats 'Paid' and 'paid' as EQUAL in WHERE, GROUP BY, SELECT
//     DISTINCT, IN and ORDER BY, and sorts NULL first on ASC and last on
//     DESC (NULL is its smallest value); DuckDB's defaults do neither, so a
//     copy-served statement answered differently from MySQL without any
//     error. nocase folds case and NOTHING ELSE (#2532): accents, 'ß' and
//     'ss', full-width forms and ligatures stay apart, where MySQL equates
//     them, and ORDER BY sorts punctuation by code point and accented
//     letters after 'z'. For equality (=, IN, a join on equal values) that
//     means fewer matches than MySQL; for everything built on NOT being
//     equal or on order it means MORE: <> and NOT IN keep 'café' when asked
//     to drop 'cafe', an anti-join keeps rows MySQL drops, DISTINCT and
//     GROUP BY return more rows, a range (> 'y') takes accented words, and
//     ORDER BY/LIMIT/MIN/MAX pick other rows (collations_2083_test.go
//     measures the pairs; docs/time-travel-sql.md lists every effect).
//     Under read routing a statement whose answer they would change goes
//     to MySQL instead (#2533): the caller refuses it, or ends the views
//     script with a check of the values (DeclineSQL).
//     nocase.icu_noaccent, the default from #2083 to #2532, matched MySQL
//     on 56 of the 57 measured pairs but cost 1.6-1.8x on the text-grouping
//     query it was measured on (nocase: 1.1-1.4x), against no collation;
//     nocase.noaccent, the default before it,
//     also folds accents but equated far more texts MySQL keeps apart
//     (combining marks, Indic vowel signs), the dangerous direction. A
//     collation the engine does not have fails this SET, and runJob fails
//     the statement on any lock-down error, so no worker can end up
//     answering under another collation. LIKE/REGEXP, count(DISTINCT ...)
//     and the string-search functions (instr, position, contains) do NOT
//     fold (DuckDB #10416 for LIKE), which the read router vetoes; a column
//     MySQL declares _cs becomes case-insensitive here. A _bin column does
//     not: its state view gives it COLLATE C (views.BaselineTable.BinaryText,
//     #2083), which outranks this default. The copy's OWN views are immune
//     on purpose: the delta chain compares "bintrail_pk" as its bytes
//     (baseline.TableDeltaLatestSQL), or two keys differing only in case
//     would fold into one row. Locked with the rest so a statement cannot
//     undo them.
//   - ieee_floating_point_ops = false: division and modulo by zero are NULL,
//     as on MySQL (#2083). DuckDB's default answers +Infinity, -Infinity or
//     NaN without an error, so `amount / qty` held a value on the copy for
//     the rows where MySQL holds NULL, and every COUNT, SUM, AVG and WHERE
//     over it answered differently. Nothing else changes: an overflow is
//     still Infinity and a cast from 'nan' still NaN.
//   - allowed_directories = [copy dirs]: the directories reads may touch
//     while external access is off. A path outside them, including one that
//     traverses out with "..", is a Permission Error. Note it admits WRITES
//     into these directories too (COPY ... TO succeeds); the single-SELECT
//     check in checkStatement is what keeps the copy read-only.
//   - enable_external_access = false: no file system operations outside
//     allowed_directories (read_csv('/etc/passwd'), read_parquet elsewhere,
//     glob, ATTACH a file, COPY TO elsewhere), no http:// or s3:// URLs,
//     no INSTALL (it cannot reach the extension directory), no LOAD.
//   - temp_directory = the statement's spill directory, and
//     max_temp_directory_size = its cap (#2210). Past memory_limit DuckDB
//     moves what its operators can offload (the joins and aggregates the
//     views read the delta chain through) to that directory, and the
//     statement slows down instead of failing; past the cap it fails with
//     an out-of-memory error that names the cap. The directory is the
//     parent's (Runner.spawn makes it per statement and removes it when the
//     worker exits). DuckDB admits its temp directory to reads, so the
//     statement CAN list and read this one (observed on v1.4.5: glob and
//     read_csv over it succeed): that is why it is one statement's own and
//     lives as long as the statement, holding nothing but that statement's
//     own spill. Its parent and another statement's directory stay out of
//     reach, and nothing can be written there but by the engine, since the
//     only statement admitted is one SELECT.
//     With no spill spec, temp_directory is empty and nothing is written:
//     a statement past memory_limit fails, as before #2210.
//   - lock_configuration = true: from here on every SET, RESET and config
//     PRAGMA is "Cannot change configuration option ... the configuration
//     has been locked", including this one and every setting above.
//
// Three orderings are load-bearing. TestLockdownRunsInOrderOnPinnedEngine
// pins two on the real engine: temp_directory must be set BEFORE external
// access goes off (afterwards DuckDB answers "Modifying the temp_directory
// has been disabled by configuration"), and lock_configuration must be LAST.
// TestLockdown_collationComesFromTheBinary pins the third: extension
// loading goes off BEFORE the collation is set.
// fixedSettings are the session settings that are the same for every job:
// they name no directory, no limit and nothing a statement brings. They are
// the first statements of the lockdown, and openSession also runs them before
// the job is read (#2236), because the first of each kind is slow (setting
// an ICU collation, when that was the default, took about 7 ms of the 12 a
// short statement spent between its job and its first row).
//
// The first returns freed memory to the kernel before a large reservation
// (#3444). DuckDB frees into its own jemalloc, which keeps the pages resident
// for about a second, so a hash table that grows by a large block is charged
// to the worker's cgroup on top of the pages it just left: past memory_limit,
// and toward the ceiling (fence.go) where the kernel stops the worker. When
// a single reservation is larger than this setting DuckDB purges jemalloc
// first; at its default, 512 MiB, almost none is in a worker with a 2 GiB
// limit. "64MB" is the measured value and is decimal on purpose: the test is
// "larger than", and a hash table's pointers grow in powers of two, so 64MiB
// would let the 64 MiB block through.
var fixedSettings = []string{
	"SET allocator_bulk_deallocation_flush_threshold = '64MB'",
	"SET autoinstall_known_extensions = false",
	"SET autoload_known_extensions = false",
	"SET default_collation = 'nocase'",
	"SET default_null_order = 'nulls_first_on_asc_last_on_desc'",
	"SET ieee_floating_point_ops = false",
}

// postgresSettings replace three of the session's rules for a job with
// Session.PostgresRules (#2786). Each was measured on the pinned engine
// against PostgreSQL 16 (internal/pgcompare):
//
//   - default_null_order: NULL is the largest value, so it is last in
//     ORDER BY x and first in ORDER BY x DESC.
//   - integer_division: `/` between two integers truncates toward zero (9/2
//     is 4, -9/2 is -4); with a float or a decimal on either side it keeps
//     the fraction, as before.
//   - default_collation empty is the engine's own byte comparison: 'a' = 'A'
//     is false, and so is 'a' LIKE 'A'.
//
// Not changed, because the engine has no setting for it: a division by zero
// is NULL here and an error on PostgreSQL.
var postgresSettings = []string{
	"SET default_null_order = 'nulls_last_on_asc_first_on_desc'",
	"SET integer_division = true",
	"SET default_collation = ''",
}

func lockdownStatements(copyDirs []string, spill spillSpec) []string {
	quoted := make([]string, len(copyDirs))
	for i, d := range copyDirs {
		quoted[i] = "'" + strings.ReplaceAll(d, "'", "''") + "'"
	}
	temp := []string{"SET temp_directory = ''"}
	if spill.Dir != "" && spill.MaxBytes > 0 {
		temp = []string{
			"SET temp_directory = '" + strings.ReplaceAll(spill.Dir, "'", "''") + "'",
			fmt.Sprintf("SET max_temp_directory_size = '%dMiB'", max(spill.MaxBytes>>20, 1)),
		}
	}
	return slices.Concat(fixedSettings, []string{
		"SET allowed_directories = [" + strings.Join(quoted, ", ") + "]",
	}, temp, []string{
		"SET enable_external_access = false",
		"SET lock_configuration = true",
	})
}

// allowedTableFunctions are the table functions a statement may call, at any
// depth: readers of files (DuckDB's own allowed_directories decides WHICH
// files), Parquet metadata, generators, JSON walkers, and the read-only
// pragma_* views, and the engine's catalog functions a client lists schemas,
// tables and columns with. Each is listed by name: a function a new engine
// version adds is refused until it is reviewed and listed here
// (TestTableFunctionsAreAllClassified). Left out on purpose, among the
// engine's own duckdb_* functions: those that show the engine's settings,
// secrets, extensions, file cache, temporary files, session variables or
// logs, which name folders of the host and the copy's files (#3096).
//
// Everything else is refused by name, because a SELECT-shaped statement can
// still change state through a table function after the lock (verified on
// v1.4.5): enable_logging(storage='file', ...) turns on a logger that later
// writes CSV files into the copy, disable_logging, checkpoint,
// force_checkpoint and truncate_duckdb_logs all run, query('...') and
// json_execute_serialized_sql('...') run arbitrary text hidden in a string,
// and query_table names a table by string.
var allowedTableFunctions = map[string]bool{
	"read_parquet": true, "parquet_scan": true,
	"read_csv": true, "read_csv_auto": true, "sniff_csv": true,
	"read_json": true, "read_json_auto": true, "read_json_objects": true, "read_json_objects_auto": true,
	"read_ndjson": true, "read_ndjson_auto": true, "read_ndjson_objects": true,
	"read_text": true, "read_blob": true, "glob": true,
	"parquet_metadata": true, "parquet_schema": true, "parquet_file_metadata": true,
	"parquet_kv_metadata": true, "parquet_bloom_probe": true,
	"range": true, "generate_series": true, "unnest": true, "repeat": true,
	"json_each": true, "json_tree": true,
	"pragma_version": true, "pragma_platform": true, "pragma_database_size": true,
	"pragma_storage_info": true, "pragma_table_info": true, "pragma_metadata_info": true,
	"pragma_collations": true, "pragma_show": true, "pragma_user_agent": true,
	"duckdb_columns": true, "duckdb_constraints": true, "duckdb_coordinate_systems": true,
	"duckdb_databases": true, "duckdb_dependencies": true, "duckdb_functions": true,
	"duckdb_indexes": true, "duckdb_keywords": true, "duckdb_schemas": true,
	"duckdb_sequences": true, "duckdb_tables": true, "duckdb_types": true, "duckdb_views": true,
}

// refusedScalarFunctions are the scalar functions a statement may not call
// at any depth: getvariable returns the session's variables, which the views
// set to the copy's directories. The scalar functions are many and a
// statement needs them, so these are refused by name;
// TestScalarFunctionsNamedLikeTheHostAreReviewed watches the engine's list
// for one more of the kind. current_setting is the other one of the kind,
// refused only for the settings below (refusedSettingRead).
var refusedScalarFunctions = map[string]bool{"getvariable": true}

// pathSettings are the engine's settings that hold a path, a list of
// folders, an extension repository, a proxy or where a log or profile is
// written, by every name and alias the pinned engine knows them by: their
// value is not shown on the copy (#3096). Every other setting is, through
// current_setting (the session's time zone, threads, memory, the lock).
// TestPathSettingsAreAllListed checks this against the engine's settings.
var pathSettings = map[string]bool{
	"allowed_directories": true, "allowed_paths": true,
	"autoinstall_extension_repository": true, "custom_extension_repository": true,
	"extension_directories": true, "extension_directory": true,
	"file_search_path": true, "home_directory": true, "secret_directory": true, "temp_directory": true,
	"http_logging_output": true, "log_query_path": true, "profile_output": true, "profiling_output": true,
	"http_proxy": true, "http_proxy_password": true, "http_proxy_username": true,
}

// refusedSettingRead returns why a current_setting call in the statement
// tree is refused, or "": a setting of pathSettings, or a name that is not
// written as a fixed text (an expression or a parameter could name any
// setting).
func refusedSettingRead(node any) string {
	switch x := node.(type) {
	case map[string]any:
		if name, _ := x["function_name"].(string); x["type"] == "FUNCTION" && strings.EqualFold(name, "current_setting") {
			children, _ := x["children"].([]any)
			if len(children) != 1 {
				return fmt.Sprintf("the function %s is not allowed here with %d arguments; name one setting as a text", name, len(children))
			}
			arg, _ := children[0].(map[string]any)
			value, _ := arg["value"].(map[string]any)
			setting, isText := value["value"].(string)
			if arg["type"] != "VALUE_CONSTANT" || !isText {
				return fmt.Sprintf("the function %s is not allowed here unless the setting is named as a fixed text", name)
			}
			if pathSettings[strings.ToLower(strings.TrimSpace(setting))] {
				return fmt.Sprintf("the function %s is not allowed here for %s: the engine's settings that hold a path are not shown on the copy", name, setting)
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := refusedSettingRead(x[k]); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := refusedSettingRead(e); r != "" {
				return r
			}
		}
	}
	return ""
}

// viewTextFunctions print a view's text, which names the copy's files and
// the hidden columns: refused on a server with hidden rules (#2529), like
// viewTextCatalogs.
var viewTextFunctions = map[string]bool{"pg_get_viewdef": true}

// refusedEngineViews are the engine's own views over a refused function,
// refused on every server (#3096): pg_settings reads duckdb_settings(),
// duckdb_logs reads duckdb_logs(), pg_prepared_statements reads
// duckdb_prepared_statements(), and a table reference does not show the
// function it reads (TestEngineViewsOverRefusedFunctionsAreRefused lists
// them all). A reference of one of these names is refused however it is
// qualified or spelled, with one exception: a schema of the copy that really
// holds a relation of that name, named with that schema
// (copyOwnSettingsName). The engine resolves a name through more catalogs
// and schemas than a spelling shows, so what is refused is the name, not one
// way of writing it.
var refusedEngineViews = map[string]bool{"pg_settings": true, "duckdb_logs": true, "pg_prepared_statements": true}

// refusedShowNames are the SHOW forms the engine answers from a refused
// function (SHOW VARIABLES reads duckdb_variables()). The parse shows them as
// a SHOW of that name, not as a call.
var refusedShowNames = map[string]bool{"variables": true}

// refusedShow returns the first SHOW (or DESCRIBE, SUMMARIZE) in the
// statement tree of one of refusedShowNames, or "".
func refusedShow(node any) string {
	switch x := node.(type) {
	case map[string]any:
		if t, _ := x["type"].(string); t == "SHOW_REF" {
			// The parser keeps the name as an identifier, in double quotes
			// ("variables").
			name, _ := x["table_name"].(string)
			if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
				name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
			}
			if refusedShowNames[strings.ToLower(name)] {
				return name
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := refusedShow(x[k]); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := refusedShow(e); r != "" {
				return r
			}
		}
	}
	return ""
}

// engineSchemas are the schemas of the engine's own catalog views: a
// settings name in one of them is never the copy's.
var engineSchemas = map[string]bool{"pg_catalog": true, "information_schema": true}

// settingsRef is a table reference whose name is one of refusedEngineViews.
type settingsRef struct{ catalog, schema, name string }

// mayBeTheCopys says whether the reference could name a relation of the
// copy: qualified with a schema that is not one of the engine's, in the
// copy's own database or in none. Whether that schema really holds one is
// asked of the session once the views are in (copyOwnSettingsName).
func (r settingsRef) mayBeTheCopys() bool {
	c, s := strings.ToLower(r.catalog), strings.ToLower(r.schema)
	return s != "" && !engineSchemas[s] && (c == "" || c == "memory")
}

// refusedFunctionCall returns the first function call in the statement tree
// whose name is in names, or "". A call is a node of type FUNCTION at any
// depth (the select list, WHERE, a CTE, a subquery, the arguments of a table
// function); the name is compared without regard to case or to a schema
// written before it.
func refusedFunctionCall(node any, names map[string]bool) string {
	switch x := node.(type) {
	case map[string]any:
		if x["type"] == "FUNCTION" {
			name, _ := x["function_name"].(string)
			if names[strings.ToLower(name)] {
				return name
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := refusedFunctionCall(x[k], names); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := refusedFunctionCall(e, names); r != "" {
				return r
			}
		}
	}
	return ""
}

// settingsCatalogRefs returns every table reference in the statement tree
// whose name is one of refusedEngineViews, however it is qualified.
func settingsCatalogRefs(node any) []settingsRef {
	var out []settingsRef
	var walk func(any)
	walk = func(node any) {
		switch x := node.(type) {
		case map[string]any:
			if x["type"] == "BASE_TABLE" {
				name, _ := x["table_name"].(string)
				if refusedEngineViews[strings.ToLower(name)] {
					schema, _ := x["schema_name"].(string)
					catalog, _ := x["catalog_name"].(string)
					out = append(out, settingsRef{catalog: catalog, schema: schema, name: name})
				}
			}
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(x[k])
			}
		case []any:
			for _, e := range x {
				walk(e)
			}
		}
	}
	walk(node)
	return out
}

// settingsRefusal is the reason a statement naming one of the engine's
// refusedEngineViews is refused.
func settingsRefusal(name string) string {
	return fmt.Sprintf("%s is not allowed here: it shows the engine's own settings or state, which the copy does not show; "+
		"a table of the copy with that name is read when named with its schema (schema.%s)", name, name)
}

// copyOwnSettingsName refuses, once the copy's views are in, a reference
// that mayBeTheCopys but names no relation the copy really has: then the
// engine would resolve it to its own view. "" when every one is the copy's.
// A check that cannot run is an error, not a refusal: the statement does not
// run either way, and the reason is the real one.
func copyOwnSettingsName(ctx context.Context, conn *sql.Conn, refs []settingsRef) (string, error) {
	for _, r := range refs {
		var n int
		err := conn.QueryRowContext(ctx, `SELECT count(*) FROM (
			SELECT schema_name, view_name AS name FROM duckdb_views() WHERE NOT internal AND database_name = 'memory'
			UNION ALL SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'memory')
			WHERE lower(schema_name) = lower(?) AND lower(name) = lower(?)`, r.schema, r.name).Scan(&n)
		if err != nil {
			return "", fmt.Errorf("could not check whether %s.%s is a table of the copy: %w", r.schema, r.name, err)
		}
		if n == 0 {
			return settingsRefusal(r.name), nil
		}
	}
	return "", nil
}

// fileReaderFunctions are the allowed table functions that read a file of the
// copy, or the SQL of the views over it, directly: refused on a server with
// hidden rules (#2529), where only the views may read the files.
var fileReaderFunctions = map[string]bool{
	"read_parquet": true, "parquet_scan": true,
	"read_csv": true, "read_csv_auto": true, "sniff_csv": true,
	"read_json": true, "read_json_auto": true, "read_json_objects": true, "read_json_objects_auto": true,
	"read_ndjson": true, "read_ndjson_auto": true, "read_ndjson_objects": true,
	"read_text": true, "read_blob": true, "glob": true,
	"parquet_metadata": true, "parquet_schema": true, "parquet_file_metadata": true,
	"parquet_kv_metadata": true, "parquet_bloom_probe": true,
	"duckdb_views": true,
}

// viewTextCatalogs are the catalog relations that print the views' SQL, which
// names the copy's files and the hidden columns (#2529).
var viewTextCatalogs = map[string]bool{
	"duckdb_views": true, "sqlite_master": true, "sqlite_schema": true,
	"sqlite_temp_master": true, "sqlite_temp_schema": true, "pg_views": true,
}

// fileOrViewTextRef returns what a table reference in the statement tree
// reads that only the views may: a file named in quotes (a replacement scan,
// which DuckDB's parser keeps as a table reference, not a function call), or
// a catalog relation that prints the views' text. "" when there is none. The
// walk is over every BASE_TABLE node at any depth, CTE bodies included.
func fileOrViewTextRef(node any) string {
	switch x := node.(type) {
	case map[string]any:
		if x["type"] == "BASE_TABLE" {
			name, _ := x["table_name"].(string)
			schema, _ := x["schema_name"].(string)
			lname, lschema := strings.ToLower(name), strings.ToLower(schema)
			switch {
			case strings.ContainsAny(name, `/\`):
				return "reading a file by its path"
			case viewTextCatalogs[lname], lschema == "information_schema" && lname == "views":
				return name
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := fileOrViewTextRef(x[k]); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := fileOrViewTextRef(e); r != "" {
				return r
			}
		}
	}
	return ""
}

// fileReaderFunction returns the first table function in the statement tree
// that reads a file of the copy directly, or "".
func fileReaderFunction(node any) string {
	switch x := node.(type) {
	case map[string]any:
		if x["type"] == "TABLE_FUNCTION" {
			fn, _ := x["function"].(map[string]any)
			name, _ := fn["function_name"].(string)
			if fileReaderFunctions[strings.ToLower(name)] {
				return name
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := fileReaderFunction(x[k]); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := fileReaderFunction(e); r != "" {
				return r
			}
		}
	}
	return ""
}

func tableFunctionAllowed(name string) bool {
	return allowedTableFunctions[name]
}

// refusedTableFunction walks the serialized statement tree and returns the
// first table function that is not allowed, or "" when every one is. A
// table function is the node DuckDB serializes as type TABLE_FUNCTION with
// its call under "function"; it can sit in FROM, a join side, a CTE, a
// subquery anywhere (select list, WHERE, LIMIT), a LATERAL, or a set
// operation side, so the walk is over every key of every object. A
// TABLE_FUNCTION node whose call cannot be read is refused too: unknown is
// not allowed.
func refusedTableFunction(node any) string {
	switch x := node.(type) {
	case map[string]any:
		if x["type"] == "TABLE_FUNCTION" {
			fn, _ := x["function"].(map[string]any)
			name, _ := fn["function_name"].(string)
			if name == "" {
				return "(unrecognized table function)"
			}
			if _, since := sinceCall(x); !since && !tableFunctionAllowed(strings.ToLower(name)) {
				return name
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r := refusedTableFunction(x[k]); r != "" {
				return r
			}
		}
	case []any:
		for _, e := range x {
			if r := refusedTableFunction(e); r != "" {
				return r
			}
		}
	}
	return ""
}

// parseStatement asks DuckDB's own parser what the text is, through
// json_serialize_sql (built into the engine; verified on v1.4.5), and returns
// a refusal reason, or "" when the text is exactly one SELECT-shaped
// statement whose table functions are all allowed. The serializer accepts
// SELECT, FROM-first, VALUES, WITH, set operations, DESCRIBE, SHOW and
// SUMMARIZE, and reports "Only SELECT statements can be serialized" for
// everything else (COPY, CREATE, ATTACH, INSTALL, LOAD, SET, RESET, PRAGMA,
// CALL, EXPLAIN, INSERT, a top-level PIVOT, ...). A comment or
// whitespace-only text parses to zero statements.
//
// The parsed statement comes back with the verdict so the caller can read
// what it names (collectRefs) from the same parse that allowed it.
func parseStatement(ctx context.Context, conn *sql.Conn, text string, noFileReaders bool) (any, string) {
	var raw string
	if err := conn.QueryRowContext(ctx, "SELECT json_serialize_sql(?::VARCHAR)::VARCHAR", text).Scan(&raw); err != nil {
		return nil, "could not parse the statement: " + err.Error()
	}
	var parsed struct {
		Error        bool   `json:"error"`
		ErrorType    string `json:"error_type"`
		ErrorMessage string `json:"error_message"`
		Statements   []any  `json:"statements"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil, "could not parse the statement: " + err.Error()
	}
	switch {
	case parsed.Error && strings.Contains(parsed.ErrorMessage, "Only SELECT statements"):
		return nil, "only a single SELECT statement can run here (no COPY, CREATE, ATTACH, INSTALL, LOAD, SET, PRAGMA or CALL)"
	case parsed.Error && parsed.ErrorType == "parser":
		return nil, syntaxErrorPrefix + parsed.ErrorMessage
	case parsed.Error:
		return nil, parsed.ErrorType + " error: " + parsed.ErrorMessage
	case len(parsed.Statements) == 0:
		return nil, "the query is empty"
	case len(parsed.Statements) > 1:
		return nil, fmt.Sprintf("one statement at a time: %d statements were given", len(parsed.Statements))
	}
	if noFileReaders {
		if what := fileOrViewTextRef(parsed.Statements[0]); what != "" {
			return nil, fmt.Sprintf("%s is not allowed on this server: it hides some tables and columns, and the copy's files and the views' text hold them; query its tables by name", what)
		}
		if name := fileReaderFunction(parsed.Statements[0]); name != "" {
			return nil, fmt.Sprintf("%s is not allowed on this server: it hides some tables and columns, and the copy's files hold them; query its tables by name", name)
		}
		if name := refusedFunctionCall(parsed.Statements[0], viewTextFunctions); name != "" {
			return nil, fmt.Sprintf("%s is not allowed on this server: it hides some tables and columns, and the views' text holds them; query its tables by name", name)
		}
	}
	if name := refusedTableFunction(parsed.Statements[0]); name != "" {
		return nil, fmt.Sprintf("the table function %s is not allowed here; only readers (read_parquet, glob, the parquet_* metadata functions, range, unnest, json_each) and the catalog (duckdb_tables, duckdb_columns, duckdb_schemas, duckdb_views and the like) can run on the copy", name)
	}
	if name := refusedFunctionCall(parsed.Statements[0], refusedScalarFunctions); name != "" {
		return nil, fmt.Sprintf("the function %s is not allowed here: the session's variables are not shown on the copy", name)
	}
	if reason := refusedSettingRead(parsed.Statements[0]); reason != "" {
		return nil, reason
	}
	for _, ref := range settingsCatalogRefs(parsed.Statements[0]) {
		if !ref.mayBeTheCopys() {
			return nil, settingsRefusal(ref.name)
		}
	}
	if name := refusedShow(parsed.Statements[0]); name != "" {
		return nil, fmt.Sprintf("SHOW %s is not allowed here: the session's variables are not shown on the copy", name)
	}
	return parsed.Statements[0], ""
}

// infinityText is "infinity" or "-infinity" for a DATE or a timestamp that
// holds one, and "" for every other value. PostgreSQL has both, a copy of a
// PostgreSQL table keeps them, and the engine prints them by those words.
// The driver cannot say so: it hands over a time.Time, and the engine's
// infinity is the largest number its type counts in (days for a DATE; the
// unit of the type for a timestamp), so it arrives as a date in the year
// 5881580 or a timestamp in 294247 that reads like any other. No value of
// those types is that number without being infinity.
func infinityText(x time.Time, typ string) string {
	var n, most int64 = 0, math.MaxInt64
	switch {
	case typ == "DATE":
		n, most = x.Unix()/86400, math.MaxInt32
	case typ == "TIMESTAMP_S":
		n = x.Unix()
	case typ == "TIMESTAMP_MS":
		n = x.UnixMilli()
	case typ == "TIMESTAMP_NS":
		n = x.UnixNano()
	case strings.HasPrefix(typ, "TIMESTAMP"):
		n = x.UnixMicro()
	default:
		return ""
	}
	switch n {
	case most:
		return "infinity"
	case -most:
		return "-infinity"
	}
	return ""
}

// renderer turns driver values into cells and counts the ones it cut.
// base64Binary: a binary column's cells are always their bytes in base64
// (wireJob.BinaryBase64); binaryCut counts the ones of those it cut, which
// truncated counts too.
type renderer struct {
	truncated    int
	binaryCut    int
	base64Binary bool
}

// BinaryType says a column of this DuckDB type holds bytes rather than
// text: a BLOB, or a GEOMETRY, which arrives as its bytes too. Not a nested
// type, whatever its elements, and not a UUID or a BIT, which are text.
//
// The worker and the MySQL port both decide by it (#3733): for a caller
// that asks (Session.MySQLText), every non-NULL cell of such a column is
// its bytes in base64, and the port turns each back into the bytes.
func BinaryType(duckType string) bool {
	upper := strings.ToUpper(strings.TrimSpace(duckType))
	if strings.HasSuffix(upper, "]") {
		return false
	}
	if i := strings.IndexByte(upper, '('); i >= 0 {
		upper = strings.TrimSpace(upper[:i])
	}
	switch upper {
	case "BLOB", "BYTEA", "BINARY", "VARBINARY", "GEOMETRY", "WKB_BLOB":
		return true
	}
	return false
}

// column renders one value of a result's column: cell, but for a binary
// column under base64Binary, whose value is always base64 (standard, with
// padding), so that a reader can tell the bytes whatever they are. Base64
// and not the hexadecimal of a page's cell: the answer's size is counted as
// it travels, and hexadecimal is twice the bytes. More bytes than
// MaxCellBytes are cut there and counted apart (binaryCut): no marker is
// added, which would read as data, so the port does not return the answer.
func (r *renderer) column(v any, typ string) any {
	if !r.base64Binary || v == nil || !BinaryType(typ) {
		return r.cell(v, typ)
	}
	var b []byte
	switch x := v.(type) {
	case []byte:
		b = x
	case string:
		b = []byte(x)
	default:
		// The driver hands a BLOB and a GEOMETRY over as bytes. Anything
		// else has no bytes to send: the cell is one the port refuses
		// (no text, which could read as base64).
		return false
	}
	if len(b) > MaxCellBytes {
		b = b[:MaxCellBytes]
		r.truncated++
		r.binaryCut++
	}
	return base64.StdEncoding.EncodeToString(b)
}

// cell renders one value as a JSON-shaped cell (see Result). typ is the
// driver's type name for the value (DatabaseTypeName), used where its Go value does not say
// which type it holds: a DATE, a TIME, a TIMETZ and a TIMESTAMP all arrive
// as time.Time, a UUID and a GEOMETRY as []byte. An element of a nested
// value gets the type read out of its column's (listElemType,
// structFieldTypes, mapTypes), or "" when that cannot be read. Text longer
// than MaxCellBytes is cut (on a rune boundary) and marked.
func (r *renderer) cell(v any, typ string) any {
	switch x := v.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return x
	case string:
		return r.text(x)
	case float32:
		return floatCell(float64(x))
	case float64:
		return floatCell(x)
	case time.Time:
		if inf := infinityText(x, typ); inf != "" {
			return inf
		}
		switch {
		case typ == "DATE":
			return x.Format("2006-01-02")
		case typ == "TIMETZ":
			return timeTZText(x)
		case typ == "TIME" || strings.HasPrefix(typ, "TIME "):
			return x.Format("15:04:05.999999")
		default:
			return x.UTC().Format(time.RFC3339Nano)
		}
	case []byte:
		if typ == "UUID" && len(x) == 16 {
			return uuidText(x)
		}
		// A GEOMETRY (built into the engine since DuckDB 1.5) arrives as its
		// WKB bytes, which can be valid UTF-8 (POINT(0 0) is), so it is always
		// hex rather than read as text.
		if utf8.Valid(x) && typ != "GEOMETRY" {
			return r.text(string(x))
		}
		return r.text("0x" + strings.ToUpper(hex.EncodeToString(x)))
	case *big.Int:
		return x.String()
	case duckdb.Decimal:
		return decimalText(x)
	case duckdb.Interval:
		return intervalText(x)
	case []any:
		elem := listElemType(typ)
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = r.cell(e, elem)
		}
		return out
	case map[string]any:
		// A STRUCT: each field by its own type.
		fields := structFieldTypes(typ)
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = r.cell(e, fields[k])
		}
		return out
	case duckdb.OrderedMap:
		// A MAP is the driver's own map type, keyed by any value (since
		// duckdb-go v2.105xx, the DuckDB 1.5 driver, an OrderedMap;
		// duckdb.Map is deprecated and no longer returned). Rendered like a STRUCT, each key by
		// its cell text, so the values inside go through the same rules (a
		// DECIMAL keeps its scale) and the cell is the JSON object its column
		// is declared as. Without this case the value would reach the
		// fmt.Stringer case below and come out as "OrderedMap{a: 10}".
		keyType, valType := mapTypes(typ)
		keys, vals := x.Keys(), x.Values()
		out := make(map[string]any, len(keys))
		for i, k := range keys {
			key, ok := r.cell(k, keyType).(string)
			if !ok {
				key = fmt.Sprint(r.cell(k, keyType))
			}
			out[key] = r.cell(vals[i], valType)
		}
		return out
	case duckdb.Union:
		// A UNION holds one member: the cell is that member's value, by the
		// type of that member.
		return r.cell(x.Value, structFieldTypes(typ)[x.Tag])
	case fmt.Stringer:
		return r.text(x.String())
	default:
		return r.text(fmt.Sprint(x))
	}
}

func (r *renderer) text(s string) string {
	if len(s) <= MaxCellBytes {
		return s
	}
	cut := MaxCellBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	r.truncated++
	return s[:cut] + cellTruncatedMarker
}

// decimalText prints a DECIMAL with exactly its scale, trailing zeros kept:
// 10.00 for a DECIMAL(10,2), as MySQL prints one (#2083). The driver's own
// Decimal.String trims them ("10"), which reads as a different answer to a
// program that compares the returned text. The digits come from the unscaled
// integer, so nothing is rounded whatever the width.
func decimalText(d duckdb.Decimal) string {
	if d.Value == nil {
		// The driver fills Value for every storage width it knows. A cell
		// without one has no number to print, and a made-up "0" would read as
		// data: fail the statement (runJob reports the panic as its error).
		panic("a DECIMAL cell arrived from the driver without a value")
	}
	digits := d.Value.String()
	sign := ""
	if strings.HasPrefix(digits, "-") {
		sign, digits = "-", digits[1:]
	}
	scale := int(d.Scale)
	if scale == 0 {
		return sign + digits
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	return sign + digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
}

// floatCell keeps a finite float as a number and renders the values JSON
// cannot carry as text.
func floatCell(f float64) any {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return f
}

// catalogSchema finds the schema the views created under that name and
// returns it as the catalog spells it. Names match the way DuckDB's own
// lookup matches them: ASCII letters without regard to case, every other
// byte exactly. So "SHOP" finds shop, and "été" does not find Été.
//
// The comparison is done here and not in SQL on purpose. In SQL it would run
// under the session's default collation, which folds case beyond ASCII
// ('été' with 'ÉTÉ'), and lower() folds all of Unicode: both said a schema existed under a name SET search_path then
// refused, which failed every statement on the connection. A lookup failure
// reads as absent, which is the safe side (the default stays).
func catalogSchema(ctx context.Context, conn *sql.Conn, schema string) (string, bool) {
	rows, err := conn.QueryContext(ctx, "SELECT schema_name FROM information_schema.schemata")
	if err != nil {
		return "", false
	}
	defer rows.Close()
	found, ok := "", false
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", false
		}
		switch {
		case name == schema:
			return name, true
		case !ok && asciiEqualFold(name, schema):
			found, ok = name, true
		}
	}
	if rows.Err() != nil {
		return "", false
	}
	return found, ok
}

// asciiEqualFold reports whether two names are equal once ASCII letters are
// folded, comparing every other byte as it is.
func asciiEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

// searchPathLiteral renders one schema name as the string literal SET
// search_path takes: the name as a quoted identifier (so a space, a comma
// or a double quote inside it is part of the name, not a separator), inside
// a single-quoted string.
func searchPathLiteral(schema string) string {
	ident := `"` + strings.ReplaceAll(schema, `"`, `""`) + `"`
	return "'" + strings.ReplaceAll(ident, "'", "''") + "'"
}

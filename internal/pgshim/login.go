package pgshim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/pgtext"
	"github.com/dbtrail/dbtrail/internal/shim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// This file is the front-end's second mode: a port that runs ordinary
// read-only SQL on a server's Parquet copy, for a host that brings its own
// login (Config.Login). The router uses it for its PostgreSQL-protocol port,
// next to the MySQL one; `bintrail-pg flashback` keeps the first mode, a
// shim.yaml tenant and time travel alone.
//
// What a client gets is the copy's SQL over a PostgreSQL wire: the simple
// and the extended query protocol (extended.go), every column announced with
// its PostgreSQL type and written the way PostgreSQL writes a value of that
// type (pgtext.Cell; in binary when the client asks, coltypes.go), and nothing
// that writes.
// The login is SCRAM-SHA-256 (scram.go), so the password never crosses the
// wire, and the port serves TLS when the host gives it a certificate.
//
// Time travel (_flashback, _snapshot, AS OF) is served on the same
// connection when the host binds an engine for it (Binding.TimeTravel), by
// the code the first mode runs; without one it is refused by name.

// Error is a failure the client is shown: a five-character SQLSTATE and a
// message written for the person reading it.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Message }

// LoginFunc decides whether a client may connect and what its connection is
// bound to. user and database are the client's start-up parameters (database
// is user when the client named none, as PostgreSQL has it) and password is
// what the client proved in its SCRAM exchange: the login checks it against
// the passwords that open the port (Password.Matches), and a login that lets
// a client in without one matching is refused all the same. drop closes the
// connection, for a host that must put a client out later (a credential
// withdrawn). A refusal is sent to the client as a FATAL error and the
// connection is closed.
type LoginFunc func(ctx context.Context, user, database string, password *Password, drop func()) (*Binding, *Error)

// Binding is what one logged-in connection runs its statements with.
type Binding struct {
	// Run answers one statement on the copy, in what the connection set for
	// itself (opts). An *Error is sent to the client as it is; the SQL
	// sandbox's typed errors are sent by kind (freeError); anything else must
	// already be text the client can be shown.
	Run func(ctx context.Context, statement string, opts RunOptions) (sqlsandbox.Result, error)
	// Place, when set, is where the port waits before it runs a client's
	// statement on the copy: its turn, and memory for it (#3446). It comes
	// before Run and outside the share of the client's time a run may be
	// given (writtenOrderContext), so a wait teaches nothing about how the
	// statement runs, and what it gives is kept over a second run of the
	// statement. run is the context to run in; release gives back what was
	// taken. An error is a statement that was not run. nil: Run waits itself.
	Place func(ctx context.Context, opts RunOptions) (run context.Context, release func(), err error)
	// Actor is who the audit trail says read the rows.
	Actor string
	// Schema is where unqualified names resolve, for the audit record.
	Schema string
	// Group is the name of the server group the connection reads, "" for one
	// server (group_3925.go): it has no source, so the copy answers alone,
	// and its time travel is asked of every server of the group.
	Group string
	// NoPostgres says the copy is not of a PostgreSQL server (bintrail-mongo):
	// there is no answer of PostgreSQL's to differ from, so a statement runs
	// as it is written, and none is refused for what the copy would answer
	// otherwise. Only without Forward.
	NoPostgres bool
	// Catalog, when set, reads the copy's tables for the system catalog
	// statements tools send to list them (catalog.go): the tables a
	// statement on the copy can read, each column with the copy engine's
	// type, and what the source recorded of each. Nil: such statements are
	// refused.
	Catalog func(ctx context.Context) ([]CatalogTable, error)
	// CatalogStamp, when set, names the snapshot the copy reads now, read
	// without one of the copy's workers: the catalog a connection keeps
	// (catalogCacheFor) is read again as soon as it changes, not only once
	// it is ten seconds old. Nil: it is kept the ten seconds.
	CatalogStamp func(ctx context.Context) (string, error)
	// CopyTableNames, when set, is the schema and name of each table a
	// statement on the copy can read, read without one of the copy's workers:
	// what the capture gate asks of every statement sent to the source, which
	// must not wait behind the copy's reports. Nil: Catalog is read. An
	// *Error is sent to the client as it is.
	CopyTableNames func(ctx context.Context) ([][2]string, error)
	// TimeTravel, when set, answers the time-travel statements of this
	// connection (single-row _flashback and _snapshot AS OF, as the first
	// mode serves them). It reads the index and the snapshot directly. Nil:
	// a time-travel statement is refused by name.
	TimeTravel *shim.Handler
	// TimeTravelRefusal, when set, is asked before every time-travel
	// statement; a reason it returns refuses the statement with that reason.
	// It is how a host keeps time travel away from what its views hide:
	// time travel reads past the views, so rules applied in them (rows or
	// columns a server hides) would not hold here.
	TimeTravelRefusal func() string
	// Answered, when set, is told how long each statement took and whether
	// the client got an error.
	Answered func(took time.Duration, refused bool)
	// Close, when set, runs once when the connection ends.
	Close func()
	// Monitor is a connection opened with a proxy's monitor login: it opens
	// no server, and answers only the proxy's checks, an empty query, the
	// session's own statements and SELECT pg_is_in_recovery(); any other
	// statement is refused (monitorRefusal).
	Monitor bool
	// Admin is a connection opened with the admin login (Config.Admin,
	// admin_3324.go): it opens no server, answers an empty query and the
	// session's own statements, and refuses every other statement
	// (adminLoginRefusal). Only the admin login's own path may bind it: a
	// LoginFunc that returns it is refused.
	Admin bool
	// Forward, when set, is how the connection reaches the server's source,
	// which answers a transaction block the client opens, a catalog
	// statement the copy does not answer, and every statement the copy is
	// not known to answer as PostgreSQL does (forward.go, route.go). Nil:
	// those are answered as the port answers them without one.
	Forward *Forward
	// WrittenOrders, when set, is the statement shapes of the server that
	// ran out of memory on the copy in its join order and answered in the
	// order written, shared by its connections: their next statements run
	// in the order written from the start (writtenorder.go). Nil remembers
	// nothing.
	WrittenOrders *WrittenOrders
	// Routed, when set, is told which side answered each statement that
	// reached the copy or the source, and why (route.go), for the port's
	// status.
	Routed func(RouteNote)
	// RunAge, when set, says how far the data of Run's last successful run
	// on this connection reaches, asked right after it returned. With it a
	// connection the source answered is not given an older answer of the
	// copy (copyOlderThanSource); nil: the copy's answers are given as they
	// are.
	RunAge func() CopyAge
	// OlderKind, when set, says what kind of older data a note of the
	// copy's answer says it holds (console.PGOlderKind), "" for none: a
	// heavy statement answered with older data is counted under it in the
	// port's status (RouteNote.HeavyOlder, #3116).
	//
	// Its kind OlderTailsNotReady, a note of an answer read without its
	// tables' newest changes, is not sent when every table the statement
	// reads was told of already (not_captured.go): one reason per table.
	OlderKind func(note string) string
	// CopyWait, when set, waits within ctx until the copy holds every commit
	// of the source before lsn, a WAL position, and says whether it does, or
	// why not (waitForCopy). nil: nothing waits, and RunAge alone decides.
	CopyWait func(ctx context.Context, lsn uint64) (CopyWaitOutcome, string)
	// CopyStarts says the host's Run takes RunOptions.StartOnly. A statement
	// CopyWait had nothing to wait on for (CopyNoWait) is then started and
	// not run, the wait is asked again, and it runs once (#3923). Without
	// it the statement runs, and runs again when the wait asked again
	// reaches the source's position (#3905).
	CopyStarts bool
	// NotCaptured, when set, lists the copy's tables whose capture lost or
	// dropped changes since their snapshot's rows were read from the source,
	// or that have no primary key (TableNotCaptured.NoKey), asked before a
	// statement runs on the copy (not_captured.go). On a
	// connection that can fall back, a statement that reads one is answered
	// by the source (ReasonTableNotCaptured); an error sends it there too.
	// Where nothing can go to the source the copy answers, with a NOTICE that
	// names the table. nil: nothing is asked.
	NotCaptured func(ctx context.Context) ([]TableNotCaptured, error)
	// CaptureState, when set, says whether capture's record of the changes
	// it dropped is current for the server (capture_stale_3202.go), asked
	// before a statement that reads a table runs on the copy. Stale: on a
	// connection that can fall back the source answers it
	// (ReasonCaptureStateStale); elsewhere the copy does, with a NOTICE.
	// Unchecked, or an error: the copy answers, with a NOTICE. nil: nothing
	// is asked.
	CaptureState func(ctx context.Context) (CaptureState, error)
	// SourceShapes, when set, says what the source's catalog says now of
	// each table by its OID (the one its snapshot recorded): its schema and
	// name there, and the columns a snapshot would store. An OID the source
	// does not have (the table dropped, or dropped and created again) is
	// absent from the answer. Asked before a statement runs
	// on the copy, for the tables it reads (shape_3251.go): one whose shape
	// is not its snapshot's is answered by the source
	// (ReasonCopyShapeDiffers), or refused where nothing can go there. On
	// an error the copy answers, with a NOTICE (RouteNote.ShapeUnchecked);
	// a *ShapeCheckError says what the client may be told of its cause.
	// nil: nothing is asked.
	SourceShapes func(ctx context.Context, oids []uint32) (map[uint32]SourceShape, error)
	// Status, when set, answers SHOW dbtrail.router_status on this
	// connection (portstatus.go): name and value pairs, in the order to
	// show them. last is the connection's last answer, whose rows
	// (LastAnswer.Rows) the host places among its own. Nil: the statement
	// answers the last answer's rows alone.
	Status func(ctx context.Context, last LastAnswer) [][2]string
}

// OlderTailsNotReady is the kind Binding.OlderKind gives a note of an answer
// read without the newest changes of a table it reads (fresh mode); the
// host's own name for it (console.PGOlderTailsNotReady) is the same.
const OlderTailsNotReady = "tails_not_ready"

// TableNotCaptured is a table of the copy whose capture lost or dropped
// changes since its snapshot's rows were read (Binding.NotCaptured): Schema
// and Name as the copy's catalog writes them, Why in words.
type TableNotCaptured struct {
	Schema, Name, Why string
	// SnapshotRead is when the rows of its snapshot were read from the
	// source, for the notice; zero when not known.
	SnapshotRead time.Time
	// NoKey: the table has no primary key, so its captured changes cannot be
	// laid over its rows and the copy holds it as of its last full read; Why
	// says so. Not a loss of capture.
	NoKey bool
}

// CopyWaitOutcome is what Binding.CopyWait found.
type CopyWaitOutcome int

const (
	// CopyNoWait: there is nothing to wait on (no recent changes are kept
	// for the server yet: the copy's run starts them); the copy runs, and
	// RunAge decides after.
	CopyNoWait CopyWaitOutcome = iota
	// CopyReached: the copy holds every commit before the position.
	CopyReached
	// CopyNotReached: it does not within the time given, or cannot; the
	// source answers.
	CopyNotReached
)

// CopyAge is how far the data of a statement the copy ran reaches.
type CopyAge struct {
	// Read: it read a table of the copy (a statement that reads none, SELECT
	// 1 or SHOW TABLES, has no age).
	Read bool
	// Through: every change capture recorded up to this instant (a commit
	// time on the source) was in what it read; zero when that is not known,
	// as for a table read from its snapshot alone.
	Through time.Time
}

// RunOptions are what a connection set for itself that a statement on the
// copy runs in (#2769).
type RunOptions struct {
	// Schema is where unqualified names resolve: the session's search_path
	// (Binding.Schema until the client sets one).
	Schema string
	// TimeZone is the session time zone as the copy's engine names it
	// (sqlsandbox.Session.TimeZone), "" for UTC.
	TimeZone string
	// Probe says the port runs it for itself (a schema or time zone check
	// of a SET), not as an answer to the client: the host must not count it
	// as one.
	Probe bool
	// NeedTails says the answer is not given from the snapshot alone
	// (session.freshRefusals): in fresh mode, when a table it reads has no
	// recent changes ready over its snapshot in the copy's wait for them,
	// the host refuses the statement before running it, with a
	// *sqlsandbox.MayHaveChangedError, and the source answers it (#3086,
	// #3116). Without it the snapshot alone answers, with a notice that
	// says so.
	NeedTails bool
	// NoOlderTails says the answer is not given with recent changes older
	// than an earlier answer of the copy on this connection read
	// (session.freshRefusals): in fresh mode the host refuses the statement
	// before running it, with a *sqlsandbox.MayHaveChangedError, and the
	// source answers it (#3116). Without it the older changes answer, with
	// a notice that says so. NeedTails and NoOlderTails together are the
	// two cases a routed MySQL statement is refused in
	// (sqlsandbox.Session.StrictStar).
	NoOlderTails bool
	// StartOnly says the statement is not to be run: the host starts the
	// recent changes of the tables it reads, as its run would, gives every
	// refusal it would give before running it, and where it would run it
	// answers sqlsandbox.ErrStartedOnly (#3923). A statement for which it
	// has nothing to start (it reads no table of the copy, or the server
	// keeps no recent changes) is run. Set only when Binding.CopyStarts is.
	StartOnly bool
	// Trimmed are the names (lowercased) of the char(n) columns the screen
	// took as read without their padding (trimmed.go): the host refuses the
	// statement before running it, with a *sqlsandbox.MayHaveChangedError,
	// when a table it reads holds one as a char(n) its view does not trim,
	// and the source answers it. TrimmedUnknown among them: which ones could
	// not be read.
	Trimmed []string
	// FastLane says the source's plan of the statement reads one table and
	// joins nothing (fastlane.go): the host may run it on a worker it keeps
	// for such statements, so it does not wait behind a report. False when
	// there was no plan, and for a probe.
	FastLane bool
	// JoinNDV is the source's count of distinct values of each column, by
	// lowercased name, for the copy's join check (sqlsandbox.Session.JoinNDV,
	// joinstats.go): the host refuses the statement before running it, with
	// a *sqlsandbox.JoinTooBigError, when its joins would explode in the
	// copy's order and in the order written, and the source answers it. Set
	// only on a connection that can send a statement to its source, for the
	// tables the statement reads, and only for one that can join two inputs.
	// Nil: no check.
	JoinNDV map[string]float64
	// KeepJoinOrder runs the statement with its joins in the order written
	// (sqlsandbox.Session.KeepJoinOrder): its shape ran out of memory in the
	// copy's own order before and answered in this one (writtenorder.go), or
	// was slow there and is tried in this one (writtenorder_slow.go).
	KeepJoinOrder bool
	// MemoryWait says the statement may be made to wait for the machine to
	// have memory for it (#3446): a query of the client that reads a table.
	// False for a probe, a Describe, a command of the copy's own and a
	// statement that reads none. MemoryToSource says it can go to the source
	// when there is none: the host then refuses it, before running it, with
	// a *NoMemoryError. Without it, the statement runs once its wait is over.
	MemoryWait, MemoryToSource bool
	// Placed: Binding.Place was asked, and the statement has its place.
	Placed bool
}

// TrimmedUnknown, among RunOptions.Trimmed, says which columns a statement
// takes as trimmed could not be read: any table it reads that holds a
// trimmed char(n) refuses it (console.PGTrimmedUnknown).
const TrimmedUnknown = "\x00"

// runOptions are the options the connection's next statement runs in.
func (s *session) runOptions() RunOptions {
	return RunOptions{Schema: s.schema(), TimeZone: s.set.zone.duck, FastLane: s.fastLane}
}

// handleLoginConn runs one connection of a port with a login of its own.
func handleLoginConn(ctx context.Context, c net.Conn, cfg Config, pt *portTLS, cancels *cancelRegistry, logger *slog.Logger, place *connPlace, drained *drainStats) {
	// The first defer, so the last to run: one connection's panic is logged
	// with its stack and ends that connection, not the process the port
	// shares with every other one.
	defer func() {
		if r := recover(); r != nil {
			logger.Error("pgshim: a connection ended in a panic", "panic", fmt.Sprint(r), "remote", c.RemoteAddr(), "stack", string(debug.Stack()))
		}
	}()
	defer c.Close()

	// The socket is read on a goroutine of its own (shim.WatchConn), so a
	// client that hangs up in the middle of a statement ends connCtx at once
	// and its statement stops, instead of running to the end for nobody.
	//
	// The connection does not end with the port's context (#3320): until it
	// has logged in it is closed at once when the port shuts down, as
	// before; once it has, the shutdown tells it so (drain_3320.go).
	wc, connCtx, stop := shim.WatchConn(context.WithoutCancel(ctx), c)
	defer stop()
	stopClose := context.AfterFunc(connCtx, func() { _ = c.Close() })
	defer stopClose()
	// The shutdown's count is made on a goroutine of its own, so a connection
	// that finds the shutdown has begun waits for it (#3834): one that left
	// first let the port log its line without this connection in it.
	counted := make(chan struct{})
	stopPreLogin := context.AfterFunc(ctx, func() {
		if drained != nil {
			drained.beforeLogin.Add(1)
		}
		close(counted)
		stop()
	})
	// preLogin says whether the connection got past its login before the
	// port's shutdown began. Called on this goroutine only.
	var asked, loggedIn bool
	preLogin := func() bool {
		if !asked {
			asked = true
			if loggedIn = stopPreLogin(); !loggedIn {
				<-counted
			}
		}
		return loggedIn
	}
	defer preLogin()

	// A client has this long to log in. A socket that connects and says
	// nothing, or stops at the password, would otherwise hold one of the
	// port's connections for as long as it liked, and a handful of them
	// would keep every real client out.
	loginTimer := time.AfterFunc(loginTimeout, func() { _ = c.Close() })
	defer loginTimer.Stop()

	// TLS, when the client asks for it, runs over the watched connection:
	// the socket has one reader, the watcher, and TLS reads what it relays.
	conn, encrypted, err := negotiate(connCtx, wc, pt)
	if err != nil {
		logNegotiateFailure(logger, err, c.RemoteAddr())
		return
	}
	defer conn.Close()
	// Written in pieces, each with its own deadline: a client that stops
	// reading its answer is cut, and what the port held for it is given
	// back (resultbudget.go). On TLS through it, so the answers are
	// encrypted.
	be := pgproto3.NewBackend(conn, &deadlineWriter{c: conn, logger: logger})
	startup, err := receiveStartup(be, cancels, logger)
	if err != nil {
		logger.Debug("pgshim startup failed", "err", err, "remote", c.RemoteAddr())
		return
	}
	if startup == nil {
		return // CancelRequest / clean close
	}
	user := startup.Parameters["user"]
	database := startup.Parameters["database"]
	if database == "" {
		database = user
	}
	place.spoke.Store(true)
	var bound *Binding
	var refused *Error
	var password *Password // the SCRAM proof; nil for the admin login
	admin := cfg.Admin.applies(user)
	if admin {
		// The admin login (admin_3324.go): its password in clear text, so
		// never asked for on a connection without TLS.
		if !encrypted {
			logger.Info("pgshim: the web console's login was refused for not using TLS", "user", user, "remote", c.RemoteAddr())
			sendFatal(be, "28000", adminNeedsTLS)
			return
		}
		if cfg.Admin.Allow != nil {
			if no := cfg.Admin.Allow(c.RemoteAddr()); no != nil {
				logger.Info("pgshim: the web console's login was refused before its password was asked for", "user", user, "code", no.Code, "reason", no.Message, "remote", c.RemoteAddr())
				sendFatal(be, no.Code, no.Message)
				return
			}
		}
		clear, err := cleartextExchange(be)
		if err != nil {
			logger.Debug("pgshim: no password was sent", "err", err, "user", user, "remote", c.RemoteAddr())
			return
		}
		if !place.loggedIn() {
			logger.Info("pgshim: "+errLostPlace.Error(), "user", user, "database", database, "remote", c.RemoteAddr())
			return
		}
		bound, refused = cfg.Admin.Login(connCtx, c.RemoteAddr(), user, database, clear, func() { _ = c.Close() })
		if refused == nil && bound != nil && !bound.Admin {
			// The admin's check opens no server: a binding that is not the
			// admin's is a bug of the host's, and the client is not let in on
			// it.
			logger.Error("pgshim: the admin login bound a connection that is not the admin's; refused", "user", user, "remote", c.RemoteAddr())
			if bound.Close != nil {
				bound.Close()
			}
			bound, refused = nil, &Error{Code: "28P01", Message: fmt.Sprintf("password authentication failed for user %q", user)}
		}
	} else {
		var err error
		password, err = scramExchange(be, encrypted, pt.bindingData())
		if err != nil {
			// Debug: psql itself closes here once, to ask for the password and
			// connect again. A malformed exchange was told why.
			logger.Debug("pgshim: no password was proved", "err", err, "user", user, "remote", c.RemoteAddr())
			return
		}
		// The client's proof reached the port: it has done its part of the login
		// and keeps its place from here, while the proof is checked and its
		// server is opened, however long that takes (prelogin.go). Unless its
		// place went to a newer connection first: its socket is closed, and its
		// proof is not checked, so nothing is logged as a wrong password.
		if !place.loggedIn() {
			logger.Info("pgshim: "+errLostPlace.Error(), "user", user, "database", database, "remote", c.RemoteAddr())
			return
		}
		bound, refused = cfg.Login(connCtx, user, database, password, func() { _ = c.Close() })
		if refused == nil && bound != nil && (!password.matched() || bound.Admin) {
			// The host let the client in without checking its password against
			// any, or as the admin, whose password SCRAM never checks: a bug of
			// the host's, and the client is not let in on it.
			logger.Error("pgshim: the login let a client in without checking its password; refused", "user", user, "remote", c.RemoteAddr())
			if bound.Close != nil {
				bound.Close()
			}
			bound, refused = nil, &Error{Code: "28P01", Message: fmt.Sprintf("password authentication failed for user %q", user)}
		}
	}
	if refused != nil || bound == nil {
		if refused == nil {
			refused = &Error{Code: "XX000", Message: "the login returned nothing to connect to"}
		}
		// With the reason: it is the text the client is shown, and "cannot
		// open server" is the operator's to fix.
		logger.Info("pgshim login refused", "user", user, "database", database, "code", refused.Code, "reason", refused.Message, "remote", c.RemoteAddr())
		sendFatal(be, refused.Code, refused.Message)
		return
	}
	if bound.Close != nil {
		defer bound.Close()
	}
	if !loginTimer.Stop() {
		// It fired: the socket is closed, or about to be.
		logger.Info("pgshim login took too long", "user", user, "database", database, "remote", c.RemoteAddr())
		return
	}
	// The session's statements run under a context the shutdown can stop
	// without closing the socket, so the client is told why.
	stmtCtx, cutStatements := context.WithCancelCause(connCtx)
	defer cutStatements(nil)
	sess := &session{be: be, bound: bound, ctx: stmtCtx, logger: logger, budget: cfg.ResultBudget}
	if bound.TimeTravel != nil {
		// The engine's statements end with the connection, as free SQL's do.
		bound.TimeTravel.BindConnContext(connCtx)
		sess.h = bound.TimeTravel
	}
	// Where unqualified names resolve, a time-travel statement's table
	// included: the schema free SQL resolves names in, until a SET
	// search_path.
	sess.currentDB = bound.Schema
	sess.database = database
	sess.initSettings(bound.Schema, user)
	target, release := cancels.register()
	defer release()
	sess.cancelTarget = target
	// From the moment the client is told its login succeeded, the port's
	// shutdown tells it before closing (drain_3320.go). One that began
	// already closed this connection: the client was never let in.
	if !preLogin() {
		return
	}
	sess.drain = newDrain(stop, cutStatements, drained, logger, "remote", c.RemoteAddr().String(), "user", user, "database", database)
	sess.drain.graceFor, sess.drain.now = cfg.DrainGrace, cfg.DrainNow
	sess.drain.enter() // held while the login is confirmed; the loop gives it back
	speak := context.AfterFunc(ctx, func() { sess.drain.shutdown(be) })
	defer func() {
		// A shutdown that began runs to its end before the connection's
		// last defers do, so the port's Serve returns once it has spoken.
		if !speak() {
			<-sess.drain.ended
		}
	}()
	defer sess.drain.leave()
	if !admin {
		sendSASLFinal(be, password)
	}
	be.Send(&pgproto3.AuthenticationOk{})
	// The start-up message's settings, as PostgreSQL applies them: after the
	// login, and a value refused ends the connection with the reason.
	if perr := sess.applyStartup(startup.Parameters); perr != nil {
		logger.Info("pgshim: a start-up parameter was refused", "user", user, "code", perr.code, "reason", perr.msg, "remote", c.RemoteAddr())
		sendFatal(be, perr.code, perr.msg)
		return
	}
	sess.welcome()
	if err := be.Flush(); err != nil {
		return
	}
	commandLoop(be, sess)
}

// loginTimeout is how long a client has, from connecting, to send its
// start-up message and its password. A variable so a test can shorten it.
var loginTimeout = 30 * time.Second

// runFree answers a statement that is not time travel on the copy.
func (s *session) runFree(qstr string) (cols []string, types []colType, rows [][][]byte, tag string, perr *pgErr) {
	started := time.Now()
	// ran: the copy ran the statement (copyRan). Failed after that, the
	// statement leaves an audit record of its failure, unless the source
	// then runs it (copyFailure, #3256).
	ran := false
	defer func() {
		if ran && perr != nil {
			s.copyFailure = &copyFail{statement: qstr, reason: s.copyReason, code: perr.code}
		}
	}()
	// The notice of tables not compared with the source's is the caller's
	// to send once the copy's answer is the client's (commitShapeNote).
	s.dropShapeNote()
	s.joinCheck, s.oomRetry, s.writtenOrder, s.captureState = "", "", "", ""
	s.notCapturedToldAll = false
	// A session time zone the copy could not be asked about when it was set
	// is asked about now (settings.go), before the statement's own context:
	// the question has its own, and the statement's must stay the one a
	// cancel request stops.
	if perr := s.zoneOnCopy(s.set.zone, true); perr != nil {
		if s.busyRefused == "" {
			s.fallTo(ReasonCopyRefused)
		}
		return nil, nil, nil, "", perr
	}
	ctx, done := s.statementContext()
	defer done()
	defer func() {
		// A client that left, a port that is closing, a cancel request and
		// the client's own statement_timeout are not the copy refusing a
		// statement: they are not counted at all.
		if s.bound.Answered != nil && ctx.Err() == nil {
			s.bound.Answered(time.Since(started), perr != nil)
		}
	}()
	// Before anything is run (#2804): a statement whose result the port has
	// no room to hold is refused here, not after the copy answered it.
	if refusal := s.admitResult(); refusal != nil {
		return nil, nil, nil, "", refusal
	}
	var res sqlsandbox.Result
	waited, apart, named := false, false, 0
	// cold: the wait before the run had nothing to wait on, and is asked
	// again after it (waitForCopyAgain, #3905).
	var cold *coldCopy
	// againWhy is why the wait asked again did not reach the position, and
	// retried that it did: the copy then ran the statement twice.
	againWhy, retried := "", false
	// startedOnly: the statement was started without being run (#3923) and
	// there was still nothing to wait on; it is not started again.
	startedOnly := false
	// release ends what the copy's last run holds; the run's answer is read
	// until the statement returns.
	release := func() {}
	defer func() { release() }()
	text, err := s.copyText(qstr)
	if err == nil {
		// A table whose columns on the source are not its snapshot's (an
		// ALTER TABLE since, shape_3251.go): the source answers, before the
		// copy does any work, heavy or not. First: what follows reads the
		// snapshot's types.
		if refusal := s.shapeRefusal(ctx, text); refusal != nil {
			return nil, nil, nil, "", refusal
		}
		// An argument of a prepared statement written into the text as a
		// literal the copy answers otherwise (args_loose_date.go): the
		// source's, before the copy does any work.
		if why := s.argsLoose; why != "" {
			s.fallTo(argumentReason(why))
			return nil, nil, nil, "", &pgErr{"0A000", "the copy does not answer this as PostgreSQL would: " + why}
		}
		// A char(n) column used where the copy counts its padding (#3068):
		// the source's, or refused where nothing is sent there.
		if !s.heavy {
			if refusal := s.paddedRefusal(text); refusal != nil {
				return nil, nil, nil, "", refusal
			}
		}
		// A table whose capture dropped its changes (not_captured.go): the
		// copy holds old rows of it, and the source answers, before the copy
		// does any work or waits for anything.
		if refusal := s.notCapturedRefusal(ctx, text); refusal != nil {
			return nil, nil, nil, "", refusal
		}
		// A capture that stopped saving its state while the source kept
		// writing (capture_stale_3202.go): its record of dropped changes is
		// not current, and the source answers, before the copy waits for
		// anything.
		if refusal := s.captureStateRefusal(ctx, text); refusal != nil {
			return nil, nil, nil, "", refusal
		}
		// On a connection the source answered, the copy first waits to
		// reach what the source showed it (#2985), or the source answers
		// instead, before the copy does any work. Unless it reads no table
		// the source answered this connection about: then it neither waits
		// nor is held back.
		apart, named = s.apartFromSource(text)
		var stop *pgErr
		if waited, cold, stop = s.waitForCopy(ctx, qstr, apart); stop != nil {
			return nil, nil, nil, "", stop
		}
	}
	for {
		if err == nil {
			// Fresh mode's two refusals before running (#3086, #3116): which of
			// them the copy is held to, by what the source's plan said of the
			// statement (freshRefusals).
			opts := s.runOptions()
			opts.NeedTails, opts.NoOlderTails = s.freshRefusals(qstr, apart && named > 0)
			opts.Trimmed = s.trimmedFor(text)
			// The join check's counts (joinstats.go), for this statement's
			// tables only.
			var want string
			opts.JoinNDV, want = s.joinNDVFor(text)
			opts.MemoryWait, opts.MemoryToSource = s.memoryWaitFor(text)
			// Nothing to wait on before the run (cold): where the host can,
			// the statement's recent changes are started without running it
			// (#3923), and the wait is asked again below.
			opts.StartOnly = cold != nil && s.bound.CopyStarts && !startedOnly
			// A shape that ran out of memory in the copy's join order and
			// answered in the order written runs in the order written from the
			// start, within half of the client's time (writtenorder.go); one
			// slow in the copy's join order is tried in the order written
			// (writtenorder_slow.go).
			run, leave := ctx, func() {}
			if s.bound.Place != nil {
				run, leave, err = s.bound.Place(ctx, opts)
				opts.Placed = err == nil
			}
			if err == nil {
				func() {
					defer leave()
					// A run that may be dropped (cold: its answer can be refused for
					// want of a wait) teaches nothing: it does not mark its shape
					// slow, nor take a trial in the order written.
					s.runMayBeDropped = cold != nil
					res, release, err = s.runRemembering(run, qstr, s.asPostgresTypes(text), opts, want)
					s.runMayBeDropped = false
				}()
				ran = copyRan(err)
			}
			if cold != nil && opts.StartOnly && errors.Is(err, sqlsandbox.ErrStartedOnly) {
				// The statement's recent changes were started and it was
				// not run (#3923): the wait is asked again, and reached, the
				// copy runs the statement, once, its answer held to the wait
				// as any other. Not reached, the source answers, as when the
				// wait before a run does not reach the position. Still
				// nothing to wait on (a capture in its first moments, whose
				// change was not indexed when they were started): the
				// statement runs as it did before, and the wait is asked
				// once more after that run (#3905), within what is left.
				again := cold
				cold, err, ran = nil, nil, false
				release()
				release, res = func() {}, sqlsandbox.Result{}
				s.joinCheck, s.oomRetry, s.writtenOrder = "", "", ""
				asked := time.Now()
				var nothing bool
				var stop *pgErr
				if waited, nothing, againWhy, stop = s.waitForCopyAfter(ctx, again); stop != nil {
					return nil, nil, nil, "", stop
				}
				switch {
				case waited:
					s.logger.Debug("pgshim: the copy started the server's recent changes before it ran the statement, and waited for the source's position")
					continue
				case nothing:
					startedOnly, againWhy = true, ""
					cold = &coldCopy{want: again.want, left: again.left - time.Since(asked)}
					continue
				}
				if perr := endedError(ctx); perr != nil {
					return nil, nil, nil, "", perr
				}
				logEveryMinute(s.logger, copyNotReachedLogKey, "pgshim: a statement went to the source: the copy did not reach what the source already answered its connection in time (said once a minute)", "why", againWhy)
				s.fallTo(ReasonCopyTooOld)
				return nil, nil, nil, "", &pgErr{"55000", "the copy did not reach what the source already answered this connection: " + againWhy}
			}
			var noMemory *NoMemoryError
			if errors.As(err, &noMemory) {
				logEveryMinute(s.logger, ReasonCopyNoMemory, "pgshim: a report is to be answered by the source: the machine had no memory available for it beside the reports running on the copy (said once a minute)", "waited", noMemory.Waited.String())
			}
			var changed *sqlsandbox.MayHaveChangedError
			if (opts.NeedTails || opts.NoOlderTails) && errors.As(err, &changed) {
				// Said at info once a minute for the process (#3116): every
				// such statement costs the source a run the copy was meant to
				// take, and /status counts them only as copy_too_old.
				logEveryMinute(s.logger, "copy_too_old", "pgshim: a statement went to the source in fresh mode: the copy's recent changes for it were not ready, or older than an earlier answer of the copy on its connection (said once a minute)", "why", changed.Reason)
			}
		}
		if res.Spool != nil {
			// Only a bug gets here: this port asks for no result in a file.
			_ = res.Spool.Close()
			if err == nil {
				err = &Error{Code: "XX000", Message: "the copy answered from a file this port did not ask for"}
			}
		}
		if err != nil {
			perr := s.statementError(ctx, err)
			if errors.Is(err, sqlsandbox.ErrResultTooLarge) {
				s.tooLarge = TooLargeBytes
			}
			if ctx.Err() == nil {
				// To the source, or refused when the copy was busy (route.go).
				perr = s.copyFailed(err, perr)
			}
			return nil, nil, nil, "", perr
		}
		// A statement read as apart that names no table, when the copy says it
		// read one, was read wrong: it is held back as any other.
		why := s.copyOlderThanSource(waited, apart && named > 0)
		if why == "" {
			break
		}
		if again := cold; again != nil {
			// The wait before the run had nothing to wait on: the run
			// started the server's recent changes, and the wait is asked
			// again (#3905). Reached, the copy runs the statement once more,
			// its answer held to the wait as any other.
			cold = nil
			// The first answer is dropped whatever the wait finds: its rows
			// are not held through the wait, and nothing of its run is
			// reported as the statement's. ran is false again: it marks an
			// answer of the copy's, an error included, that the client got
			// (#3256 records such an error), and the client never gets the
			// first run's. The source's record, or the second run's, is the
			// statement's one record.
			release()
			release, res = func() {}, sqlsandbox.Result{}
			ran = false
			s.joinCheck, s.oomRetry, s.writtenOrder = "", "", ""
			var stop *pgErr
			if waited, againWhy, stop = s.waitForCopyAgain(ctx, again); stop != nil {
				return nil, nil, nil, "", stop
			}
			if waited {
				retried = true
				continue
			}
		}
		// Nothing of it was sent: the source answers instead (#2985), unless
		// the statement already ended (endedError).
		if perr := endedError(ctx); perr != nil {
			// The client never gets this answer: no record of it as the
			// copy's failure, as when the wait asked again ends (ran).
			ran = false
			return nil, nil, nil, "", perr
		}
		said := []any{"why", why}
		if againWhy != "" {
			said = []any{"why", againWhy, "answer", why}
		}
		if retried {
			// The copy ran it twice: the second run's answer was not proven
			// either.
			said = append(said, "ran_twice", true)
		}
		logEveryMinute(s.logger, copyOlderLogKey, "pgshim: a statement went to the source: the copy could not show its answer was as new as what the source already answered its connection (said once a minute)", said...)
		s.fallTo(ReasonCopyTooOld)
		return nil, nil, nil, "", &pgErr{"55000", why}
	}
	if retried {
		s.logger.Debug("pgshim: the copy ran the statement twice: its first run started the server's recent changes, and the wait asked again after it reached the source's position")
	}
	if res.Truncated {
		// Refused, not returned short: a client would take the first rows
		// for the whole answer.
		if res.CutByCells {
			// Cut by its cells (Session.MaxCells): a wide result.
			s.tooLarge = TooLargeCells
			return nil, nil, nil, "", &pgErr{"54000", fmt.Sprintf(
				"the result has more than %d rows of %d columns, the most a result this wide returns on this port, and is not returned cut; add a LIMIT, select fewer columns, or narrow the statement",
				len(res.Rows), len(res.Columns))}
		}
		s.tooLarge = TooLargeRows
		return nil, nil, nil, "", &pgErr{"54000", fmt.Sprintf(
			"the result has more than %d rows, the most one statement returns on this port, and is not returned cut; add a LIMIT or narrow the statement",
			len(res.Rows))}
	}
	if col := writtenOtherwise(res.Columns); col != "" && s.canFallBack() {
		// A numeric declared without precision, which the copy writes with
		// all its decimals: the source writes it as PostgreSQL does. Only
		// where the source can answer; without, the copy's answer is the
		// one this port has always given.
		s.fallTo(ReasonCopyColumnsDiffer)
		return nil, nil, nil, "", &pgErr{"0A000", fmt.Sprintf("column %q is a numeric the copy writes otherwise", col)}
	}
	if res.TruncatedCells > 0 {
		// Refused too. The copy cuts a cell past its cap and ends it with a
		// marker, which a reader of text can see; here a cell is written
		// again the way PostgreSQL writes its kind, and a cut bytea would
		// come out as other bytes with no marker in sight. A notice is not
		// enough: most drivers drop it.
		s.tooLarge = TooLargeCellLength
		return nil, nil, nil, "", &pgErr{"54000", fmt.Sprintf(
			"%d cell(s) of the result are longer than the most one cell may be on this port, and are not returned cut; select fewer columns, or a part of the long one (substring, left)",
			res.TruncatedCells)}
	}
	cols = make([]string, len(res.Columns))
	types = make([]colType, len(res.Columns))
	for i, c := range res.Columns {
		cols[i] = c.Name
		types[i] = columnType(c.Type)
	}
	s.sourceTextTypes(text, types)
	rows = make([][][]byte, len(res.Rows))
	for i, r := range res.Rows {
		if len(r) != len(cols) {
			s.logger.Error("pgshim: a row of the copy's answer has the wrong number of cells", "row", i, "cells", len(r), "columns", len(cols))
			return nil, nil, nil, "", &pgErr{"XX000", "the copy's answer could not be read; DBTrail's log has the details"}
		}
		cells := make([][]byte, len(r))
		for j, v := range r {
			// A timestamp with time zone in the session's zone (SET
			// TimeZone), as PostgreSQL writes one.
			if text := pgtext.CellIn(res.Columns[j].Type, v, s.set.zone.loc); text != nil {
				// Never nil for a value: an empty string is not NULL.
				cells[j] = append([]byte{}, *text...)
			}
		}
		rows[i] = cells
	}
	// Counted from here until it is written, or refused when the budget was
	// taken while the statement ran. Before the notice and the audit
	// record: a refused answer served nobody.
	if refusal := s.holdResult(rows); refusal != nil {
		return nil, nil, nil, "", refusal
	}
	if res.Note != "" {
		if s.costHeavy() && s.bound.OlderKind != nil {
			// The copy's note is about how old what it read is: a light
			// statement would have gone to the source for it (freshRefusals).
			// Counted in /status, said at info once a minute (#3116).
			if kind := s.bound.OlderKind(res.Note); kind != "" {
				s.heavyOlder = kind
				logEveryMinute(s.logger, "heavy_older_on_copy", "pgshim: a heavy statement was answered by the copy with older data, where a light one would go to the source (said once a minute)", "kind", kind, "note", res.Note)
			}
		}
		// Every table the statement reads was named in a notice that says
		// the copy holds it as of an earlier read (tellNotCaptured): the
		// copy's note that it read them without their newest changes says
		// nothing more. One reason per table.
		told := s.notCapturedToldAll && s.bound.OlderKind != nil && s.bound.OlderKind(res.Note) == OlderTailsNotReady
		if !told {
			s.notice(res.Note)
		}
	}
	s.tellGroupMayDiffer(text)
	s.recordFree(qstr, res)
	return cols, types, rows, "SELECT " + strconv.Itoa(len(rows)), nil
}

// notice sends the client a sentence beside the statement's answer, unless
// client_min_messages is above a notice.
func (s *session) notice(msg string) {
	if messageRank["notice"] < messageRank[s.set.minMessages] {
		return
	}
	s.be.Send(&pgproto3.NoticeResponse{Severity: "NOTICE", SeverityUnlocalized: "NOTICE", Code: "00000", Message: msg})
}

// recordFree writes the audit record of a statement the copy answered: the
// same record, under the same name, as the MySQL-protocol port's
// (shim.Handler.recordFreeSQL). On the success path only, outside every lock.
func (s *session) recordFree(statement string, res sqlsandbox.Result) {
	if !ext.Auditing() {
		return
	}
	detail := map[string]string{
		"sql":       statement,
		"rows":      strconv.Itoa(len(res.Rows)),
		"truncated": strconv.FormatBool(res.Truncated),
	}
	if res.TruncatedCells > 0 {
		detail["truncated_cells"] = strconv.Itoa(res.TruncatedCells)
	}
	if res.Note != "" {
		detail["note"] = res.Note
	}
	s.record(detail, RouteCopy, s.copyReason)
}

// copyFail is a statement the copy ran and failed (runFree), waiting to be
// recorded: by recordCopyFailure, unless the source runs it after (the
// source's record is then the statement's one record).
type copyFail struct{ statement, reason, code string }

// copyRan reports whether the copy ran a statement its executor answered
// err for: every error but the executor's refusals before it runs one
// (sqlsandbox documents each of these as "not run"). An error it does not
// know counts as run: an audit trail errs toward a record.
func copyRan(err error) bool {
	var refused *sqlsandbox.RefusedError
	var unavailable *sqlsandbox.UnavailableError
	var differ *sqlsandbox.ColumnsDifferError
	var changed *sqlsandbox.MayHaveChangedError
	var tooBig *sqlsandbox.JoinTooBigError
	var behind *sqlsandbox.BehindSourceError
	var noMemory *NoMemoryError
	var busy *sqlsandbox.BusyError
	switch {
	case err == nil:
		return true
	case errors.As(err, &refused), errors.As(err, &unavailable), errors.As(err, &differ), errors.As(err, &changed),
		errors.As(err, &tooBig), errors.As(err, &behind), errors.As(err, &busy), errors.As(err, &noMemory),
		errors.Is(err, sqlsandbox.ErrBusy), errors.Is(err, sqlsandbox.ErrCopyNotLocal), errors.Is(err, sqlsandbox.ErrStartedOnly):
		return false
	}
	return true
}

// recordCopyFailure writes the record of the statement the copy ran and
// failed, when the source did not run it after: no row, and the error the
// client got. A statement that ran and failed is recorded (the owner's
// decision on #3256): an error's text can carry a value (SELECT secret::int
// names the secret), and repeated row by row it reads a column.
func (s *session) recordCopyFailure(f *copyFail) {
	if f == nil || !ext.Auditing() {
		return
	}
	s.record(map[string]string{"sql": f.statement, "rows": "0", "truncated": "false", "error": f.code}, RouteCopy, f.reason)
}

// takeCopyFailure is the copy's failure of the statement just run, and
// forgets it.
func (s *session) takeCopyFailure() *copyFail {
	f := s.copyFailure
	s.copyFailure = nil
	return f
}

// recordForwarded writes the audit record of a client's statement the
// source answered (#3256): the copy's record, under the same name, with
// route "source". The source runs it as the forwarding account, so without
// this record neither the statement nor the client that sent it would be in
// the audit trail.
//
// statement is the text as the copy's record names it: with a prepared
// statement's arguments written in, or, when they could not be, the text
// as the client wrote it and params, its arguments listed (auditParams).
// rows is how many rows of the source's answer were relayed to the client,
// over every Execute of a portal. errCode is the error that ended the
// answer, "" when none did. unread: the client ended a portal it read a
// few rows at a time before its last row. The caller writes it once per
// statement sent to the source, whatever the source answered: one
// PostgreSQL refused with an error ran there as much as one it answered.
func (s *session) recordForwarded(statement, params, reason string, rows int, errCode string, unread bool) {
	if !ext.Auditing() {
		return
	}
	detail := map[string]string{
		"sql":  statement,
		"rows": strconv.Itoa(rows),
		// The source's answer is relayed whole: nothing is cut.
		"truncated": "false",
	}
	if errCode != "" {
		detail["error"] = errCode
	}
	if params != "" {
		detail["params"] = params
	}
	if unread {
		detail["portal_suspended"] = "true"
	}
	s.record(detail, RouteSource, reason)
}

// record emits one shim/sql.run record: the side that answered (route) and
// why (route_reason, the RouteNote reason, when known), under the actor the
// login bound.
func (s *session) record(detail map[string]string, side, reason string) {
	actor := s.bound.Actor
	if actor == "" {
		actor = unboundActor
	}
	detail["protocol"] = "postgresql"
	detail["route"] = side
	if reason != "" {
		detail["route_reason"] = reason
	}
	if schema := s.schema(); schema != "" {
		detail["schema"] = schema
	}
	ext.Record(context.WithoutCancel(s.ctx), ext.AuditEvent{
		Surface: "shim",
		Action:  "sql.run",
		Actor:   actor,
		Detail:  detail,
	})
}

// unboundActor is the audit actor of a connection whose host named none: a
// visible sentinel, never a default that reads as a person.
const unboundActor = "postgresql:unbound"

// freeError turns what the copy's executor returned into the client's error.
// The codes are PostgreSQL's nearest: a client tells a statement it wrote
// wrong (class 42) from one that ran out of room or time (53, 54, 57) and
// from a fault that is not its own (XX).
func freeError(err error, logger *slog.Logger) *pgErr {
	var own *Error
	var refused *sqlsandbox.RefusedError
	var qerr *sqlsandbox.QueryError
	var timeout *sqlsandbox.TimeoutError
	var werr *sqlsandbox.WorkerError
	var behind *sqlsandbox.BehindSourceError
	var unavailable *sqlsandbox.UnavailableError
	var differ *sqlsandbox.ColumnsDifferError
	var changed *sqlsandbox.MayHaveChangedError
	var tooBig *sqlsandbox.JoinTooBigError
	var noMemory *NoMemoryError
	var stopped *stoppedErr
	switch {
	case errors.As(err, &stopped):
		return stopped.perr
	case errors.As(err, &noMemory):
		return &pgErr{"53200", noMemory.Error()}
	case errors.As(err, &tooBig):
		// program_limit_exceeded: the statement, not a fault of the copy.
		return &pgErr{"54000", tooBig.Reason}
	case errors.As(err, &own):
		return &pgErr{own.Code, own.Message}
	case errors.As(err, &refused):
		if strings.HasPrefix(refused.Reason, "syntax error") {
			// The sandbox parses the statement before it runs anything, and
			// says so in these words (sqlsandbox worker).
			return &pgErr{"42601", refused.Reason}
		}
		// The statement's shape: not a read, more than one statement, or
		// something the sandbox does not run.
		return &pgErr{"0A000", refused.Reason}
	case errors.As(err, &behind):
		return &pgErr{"55000", behind.Reason}
	case errors.As(err, &unavailable):
		return &pgErr{"55000", unavailable.Reason}
	case errors.As(err, &differ):
		return &pgErr{"22000", differ.Reason}
	case errors.As(err, &changed):
		return &pgErr{"55000", changed.Reason}
	case errors.As(err, &qerr):
		return &pgErr{engineErrorCode(qerr.Message), qerr.Message}
	case errors.As(err, &timeout):
		return &pgErr{"57014", fmt.Sprintf("the query ran longer than this server's cap of %.0f s and was stopped; narrow it", timeout.Limit.Seconds())}
	case errors.Is(err, sqlsandbox.ErrBusy):
		return &pgErr{"53000", err.Error()}
	case errors.Is(err, sqlsandbox.ErrResultTooLarge):
		return &pgErr{"54000", fmt.Sprintf("the result is larger than %d MB, the most one statement returns on this port, "+
			"and is not returned cut; add a LIMIT, select fewer columns, or narrow the statement", sqlsandbox.DefaultLimits().MaxResultBytes>>20)}
	case errors.Is(err, context.DeadlineExceeded):
		return &pgErr{"57014", "the query ran longer than this connection's cap and was stopped; narrow it"}
	case errors.Is(err, context.Canceled):
		return &pgErr{"57014", "the query was cancelled"}
	case errors.As(err, &werr):
		// Its text can carry host paths: logged here, never sent.
		logger.Error("pgshim: the SQL worker failed", "err", err)
		return &pgErr{"XX000", "the SQL worker failed before it could answer; DBTrail's log has the details"}
	default:
		logger.Warn("pgshim: statement refused", "err", err)
		return &pgErr{"XX000", err.Error()}
	}
}

// engineErrorCode reads the kind the copy's engine puts in front of its
// error. A kind this does not list is an internal error: the statement may
// be right.
func engineErrorCode(msg string) string {
	switch {
	case strings.HasPrefix(msg, "Parser Error"):
		return "42601" // syntax_error
	case strings.HasPrefix(msg, "Catalog Error") && strings.Contains(msg, "Table with name"):
		return "42P01" // undefined_table
	case strings.HasPrefix(msg, "Catalog Error"):
		return "42704" // undefined_object
	case strings.HasPrefix(msg, "Binder Error"):
		return "42000" // syntax_error_or_access_rule_violation
	case strings.HasPrefix(msg, "Conversion Error"), strings.HasPrefix(msg, "Invalid Input Error"),
		strings.HasPrefix(msg, "Out of Range Error"), strings.HasPrefix(msg, "Mismatch Type Error"):
		return "22000" // data_exception
	case strings.HasPrefix(msg, "Not implemented Error"):
		return "0A000" // feature_not_supported
	default:
		return "XX000"
	}
}

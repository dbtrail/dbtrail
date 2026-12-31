package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// FlashbackTarget is the go-mysql-free resolution of a flashback connection's
// target server (issue #996): the per-source index handle, baseline source, and
// default schema the MySQL-protocol serving layer needs to build a shim handler.
//
// It lives here — but the serving code does NOT — because internal/console is a
// read-layer package barred from linking go-mysql (#528,
// TestReadLayerDoesNotLinkGoMySQL). cmd/bintrail-console owns the protocol
// server and consumes this plain struct; nothing here imports the protocol or
// capture libraries.
type FlashbackTarget struct {
	// ID is the canonical registry id the selector resolved to (the boot id
	// for the boot entry) — the key the routing tally and metric use, so a
	// client connecting by display name and one by id count together.
	ID string
	// IndexDB is the open connection to the server's per-source index. It is
	// owned by the connManager — the serving layer must not Close it.
	IndexDB *sql.DB
	// IndexDBName is the schema where binlog_events lives (the query planner
	// scopes information_schema.PARTITIONS to it).
	IndexDBName string
	// BaselineDir / BaselineS3 are the resolved _snapshot baseline source, split
	// by scheme (dir-preferred, mirroring the console's Time-travel tab). The
	// #766 local→S3 fallback the console bundle also carries is intentionally
	// dropped — a documented single-source-parity edge for the embedded port
	// (see docs/time-travel-sql.md).
	BaselineDir string
	BaselineS3  string
	// FindBaseline is the server's own snapshot lookup (#2678): the local
	// folder, then its S3 destination when the folder holds no snapshot of
	// the table that old, the order the Time-travel tab uses
	// (bundle.findBaseline). Nil for a server with one location, which the
	// two fields above already name. BaselineBucket says it covers a bucket.
	FindBaseline   func(ctx context.Context, schema, table string, at time.Time) (string, time.Time, reconstruct.StaleWarning, error)
	BaselineBucket bool
	// PinBaseline keeps the snapshot a `_snapshot` query reads from this
	// process's cleanup of the folder until the query ends (#2691).
	PinBaseline reconstruct.PinFunc
	// NoArchive disables archive auto-discovery for this server.
	NoArchive bool
	// DefaultSchema is the source database name (from the registry SourceDSN),
	// seeded so USE-less `_flashback.<table>` queries resolve; empty for the
	// boot entry (no registry SourceDSN).
	DefaultSchema string
	// SQL runs free read-only SQL on this server's Parquet copy, the same
	// way POST /api/sql does for the browser (same sandbox, same views, same
	// caps); nil when the port cannot offer it, and SQLUnavailable says why
	// in the words the client is shown. Whether the copy is local is decided
	// per statement, inside Run, so the reason stays exact.
	SQL            *SQLOnCopy
	SQLUnavailable string
	// TimeTravelRefusal, when it returns a reason, refuses the port's
	// time-travel schemas (_flashback, _snapshot, _diff) for this server:
	// they read the index and the snapshot directly, past the views that
	// apply the server's hidden rules (#2529). Asked per statement, so a
	// rule saved while the connection is open governs its next statement.
	TimeTravelRefusal func() string
	// LikeIgnoresCase is the server's LIKE switch as saved when the
	// connection opened (ServerEntry.SQLLikeIgnoresCase): statements with
	// LIKE go to the copy, written ILIKE there.
	LikeIgnoresCase bool
	// ForwardDSN is the DSN (credentials included) the serving layer's read
	// router (#2038) opens its ONE upstream connection with: everything the
	// router does on the source (EXPLAIN, forwarded statements, prepared
	// statements, USE) runs on that connection. It is the server's
	// forwarding account (#2079), an account of its own on the source, and
	// NEVER the account the server captures with (#2317): that one reads
	// whatever capture needs, which with SELECT on every schema includes
	// MySQL's own account tables, and a credential handed out to read
	// history must not reach it. Empty when the server has no such account,
	// and ForwardRefused then says why in the words the client is shown;
	// both empty for the boot entry and for a server with no source.
	ForwardDSN string
	// ForwardRefused: the server has a source and no account the port may
	// forward with (none saved, the capture account saved as one, or a
	// saved value that cannot be read). A clause that completes "cannot be
	// routed: ...", naming what to do.
	ForwardRefused string
	// ForwardGen is the server's routed-connection generation, read before
	// the fields above: hand it to Server.TrackRoutedConn, which refuses a
	// connection whose target was read before the account last changed.
	ForwardGen uint64
	// SourceSSL is how the connection to the source uses TLS: the entry's
	// ssl_* fields (ServerEntry.SourceSSL), the value capture connects
	// with. The read router's connection must decide TLS from it, for the
	// forwarding account as for the source account, or it would cross the
	// network in clear where capture is encrypted.
	SourceSSL config.SSL
	// ViaLogin: the username is the server's application login
	// (ServerEntry.PortUser), not its id or name. Such a connection is
	// handed to Server.TrackLoginConn with the login epoch its handshake
	// started under (Server.LoginEpoch), so a login changed, moved or
	// removed while it connects is not served.
	ViaLogin bool
}

// SQLOnCopy is the free-SQL executor the embedded port hands each connection.
type SQLOnCopy struct {
	s    *Server
	b    *bundle
	user string
	// id is the server's registry id (the boot id for the daemon's own).
	id string
	// otherServers lets a statement on this connection read a table of
	// another server by a three-part name (AllowOtherServers, #3928).
	otherServers bool
	// last is what answered the connection's last statement (#2369).
	last lastAnswerState
	// seen is the highest index event id an answer on the copy held every
	// event through, on this connection: no later answer of the copy may
	// hold less (seenFloor).
	seen atomic.Uint64
	// toldSnapshotAlone says the connection was told snapshotAloneNote since
	// its last answer that read tails.
	toldSnapshotAlone atomic.Bool
	// alone is the newest snapshot (unix nanoseconds) an answer of the copy
	// on this connection read without tails for some table: no later
	// statement is answered from a copy before it (withAloneSince).
	alone atomic.Int64
}

// snapshotAloneNote is what a connection is told when an answer of the copy
// read the snapshot without tails after an earlier answer that read them:
// the server was changed to fast mode while it was open, or the tails were
// not read this time. The snapshot alone can be behind what the connection
// was shown. Said whatever the snapshot is: how far a snapshot reaches is
// not recorded for every source (a PostgreSQL snapshot keeps no event of
// the index), and "can be" stays true when it is not behind.
const snapshotAloneNote = "Answered from the snapshot alone, which can be older than an earlier answer of the copy on this connection: the server may have been changed to fast mode."

// tellSnapshotAlone decides whether an answer is told snapshotAloneNote:
// the connection had an answer that read tails (seen, its floor, not 0), it
// was not told since (told), and this answer read the copy's tables (read)
// with no tails step (tailsRan false). A statement that reads no table (a
// probe, a catalog listing, SELECT 1) says nothing and changes nothing.
func tellSnapshotAlone(seen uint64, told, read, tailsRan bool) bool {
	return seen != 0 && !told && read && !tailsRan
}

// AllowOtherServers lets the connection's statements name a table of
// another server of the installation as <server>.<schema>.<table> (#3928),
// under the rules of the SQL page (#3927). It is for a connection opened with
// the port's own password or token, which can open any server anyway: one
// opened with a server's application login reads that server and no other,
// and must never get it.
func (q *SQLOnCopy) AllowOtherServers() {
	if q != nil {
		q.otherServers = true
	}
}

// NamesOtherServer reports whether the statement names a table of another
// server right after FROM or JOIN, on a connection that may read one
// (AllowOtherServers). The port asks before it routes: such a statement is
// the copy's alone, since no source holds two servers' tables, and it is
// never sent to MySQL (shim.OtherServerNamer).
//
// It reads the text with its comments and strings blanked, not a parse. A
// three-part name after FROM or JOIN is no table in MySQL, so a statement
// MySQL would answer is never taken for one. A table of another server
// named elsewhere (after a comma) is not seen here: that statement is routed
// as before, and its copy hint sends it to the copy.
func (q *SQLOnCopy) NamesOtherServer(statement string) bool {
	if q == nil || !q.otherServers || q.s.cm == nil || q.s.cm.reg == nil {
		return false
	}
	text := sqlFoldName(blankCommentsAndStrings(statement))
	if !strings.Contains(text, ".") {
		return false
	}
	for _, e := range q.s.cm.reg.List() {
		if e.ID == q.b.serverID {
			continue
		}
		for _, a := range []string{sqlFoldName(e.ID), sqlFoldName(e.Name)} {
			if a == "" || views.TakenDatabaseName(a) {
				continue
			}
			if sqlOtherServerRef(a).MatchString(text) {
				return true
			}
		}
	}
	return false
}

// sqlOtherServerRef matches <alias>.<name>.<name> right after FROM or JOIN,
// each part bare or in backticks or double quotes, in folded text.
func sqlOtherServerRef(alias string) *regexp.Regexp {
	const q = "[`\"]?"
	const part = q + `[^\s.` + "`" + `"(),;]+` + q
	return regexp.MustCompile(`\b(?:from|join)\s+` + q + regexp.QuoteMeta(alias) + q + `\s*\.\s*` + part + `\s*\.\s*` + part)
}

// sqlOtherServersNote is the sentence an answer that read other servers
// carries on the port.
func sqlOtherServersNote(read []sqlGuestRead) string {
	parts := make([]string, 0, len(read))
	for _, r := range read {
		name := r.Name
		if name == "" {
			name = r.ID
		}
		if r.CopyUpdatedAt != nil {
			name += " (snapshot of " + r.CopyUpdatedAt.UTC().Format(time.RFC3339) + ")"
		}
		parts = append(parts, name)
	}
	return "Also read from server " + strings.Join(parts, ", ") + ": each server is copied on its own, so this answer is not one instant."
}

// otherServerError words the copy's error for a first name part that is no
// database of the session (#3928): on a connection that may read other
// servers, which servers there are; on one opened with an application login,
// that it reads its own server only. Any other error is returned as it is.
func (q *SQLOnCopy) otherServerError(err error) error {
	if q.otherServers {
		return q.s.sqlUnknownServer(err, q.b)
	}
	var qerr *sqlsandbox.QueryError
	if !errors.As(err, &qerr) || q.s.cm == nil || q.s.cm.reg == nil {
		return err
	}
	m := sqlNoSuchCatalog.FindStringSubmatch(err.Error())
	if m == nil {
		return err
	}
	for _, e := range q.s.cm.reg.List() {
		if e.ID != q.b.serverID && (sqlFoldName(m[1]) == sqlFoldName(e.ID) || (e.Name != "" && sqlFoldName(m[1]) == sqlFoldName(e.Name))) {
			return &sqlRefusal{Status: http.StatusForbidden, Message: fmt.Sprintf(
				"%q is another server, and this connection was opened with an application login, which reads its own server only", m[1])}
		}
	}
	return err
}

// Run runs one statement; schema is where unqualified names resolve (the
// connection's USE), empty for DuckDB's default; sess is what the connection
// set for itself (its time zone and sql_select_limit). The error is one the
// client can be shown: the runner's typed errors pass through, the route's
// own refusals (the copy is not queryable here, whatever the statement)
// become a sqlsandbox.UnavailableError with wording that does not name the
// browser, and a worker failure, whose text can carry host paths, is logged
// here and replaced.
func (q *SQLOnCopy) Run(ctx context.Context, statement, schema string, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	// The server's lag limit (#2777), read per statement: a change saved
	// while the connection is open governs its next statement.
	ctx = withBehindLimit(ctx, q.id, q.s.maxBehindSourceOf(q.id))
	var unchanged sqlUnchanged
	if sess.UnchangedWithin > 0 {
		// Before the slot (#2085): a capture that is not known to be up to
		// date settles it for every statement, and one that will be refused
		// must not wait in line for the copy first. The statement's own
		// tables are asked about once the worker has parsed it.
		if why := captureBehind(q.s.captureWatermarkFor(ctx, q.id, q.b), time.Now(), sess.UnchangedWithin); why != "" {
			q.noteCopyRefused()
			return sqlsandbox.Result{}, &sqlsandbox.MayHaveChangedError{Reason: why}
		}
		unchanged = func(ctx context.Context, tables []views.BaselineTable) string {
			return q.s.copyUnchanged(ctx, q.b, q.id, tables, sess.UnchangedWithin)
		}
	}
	maxRows := q.s.sqlPortRowCap()
	if sess.ResultToFile {
		// The port sends this result from a file as the client reads it
		// (#2575): the size of the file bounds it (sqlResultFileBytes), not
		// a count of rows. MySQL would return every one.
		maxRows = math.MaxInt32
	}
	var guests *sqlGuests
	if q.otherServers {
		// What another server needs to be read from here: its archive
		// access on. The port has no session and no data profile.
		guests = q.s.sqlGuestCandidates(ctx,
			func(g *bundle) bool { return g != nil && !g.noArchive && q.s.sqlRunner != nil }, q.b, statement)
		ctx = withSQLGuests(ctx, guests)
	}
	out, err := q.s.runSQLVouched(withAloneSince(withSeenFloor(withTailsFor(ctx, q.id), q.seen.Load()), q.alone.Load()), q.b, q.user, statement, schema, maxRows, sess, unchanged)
	if errors.Is(err, errSQLStartedOnly) {
		// Not a refusal of the copy's, and not counted as one (#3923).
		return sqlsandbox.Result{}, sqlsandbox.ErrStartedOnly
	}
	if err != nil {
		q.noteCopyRefused()
		err = q.otherServerError(err)
		var werr *sqlsandbox.WorkerError
		var refusal *sqlRefusal
		var star *sqlStarRefusal
		var changed *sqlChangedRefusal
		var behind *sqlBehindRefusal
		switch {
		case errors.As(err, &behind):
			return sqlsandbox.Result{}, &sqlsandbox.BehindSourceError{Reason: behind.Error(), Unknown: behind.unknown != ""}
		case errors.As(err, &changed):
			return sqlsandbox.Result{}, &sqlsandbox.MayHaveChangedError{Reason: changed.Message}
		case errors.As(err, &star):
			// The statement's shape, not a fault of the copy (#2111).
			return sqlsandbox.Result{}, &sqlsandbox.ColumnsDifferError{Reason: star.Message}
		case sqlsandbox.DeclinedValue(err):
			// A value the copy's UNIX_TIMESTAMP or FROM_UNIXTIME (#2493), or
			// its DATE_SUB outside the years 1 to 9999 (#2611), would not
			// answer exactly: the value, not a fault of the copy.
			return sqlsandbox.Result{}, &sqlsandbox.ColumnsDifferError{Reason: err.Error()}
		case errors.As(err, &werr):
			slog.Error("console: the SQL worker failed", "error", err, "surface", "flashback port")
			return sqlsandbox.Result{}, errors.New(sqlWorkerFailedMessage)
		case errors.As(err, &refusal):
			msg := refusal.Message
			switch msg {
			case sqlCopyNotLocalMessage:
				msg = sqlCopyNotLocalPortMessage
			case sqlEventsInS3Message:
				msg = sqlEventsInS3PortMessage
			case sqlNoCopyMessage:
				if sess.PostgresRules {
					msg = pgNoCopyYet(q.s.serverName(q.id))
				}
			}
			return sqlsandbox.Result{}, &sqlsandbox.UnavailableError{Reason: msg}
		case errors.Is(err, sqlsandbox.ErrCopyNotLocal):
			return sqlsandbox.Result{}, &sqlsandbox.UnavailableError{Reason: sqlCopyNotLocalPortMessage}
		}
		return sqlsandbox.Result{}, err
	}
	q.notePendingRun(out, time.Now())
	if sess.StrictStar {
		// On a routed MySQL connection the one note of older data an answer
		// of the copy can carry is the warning of #3215 (the other cases are
		// refusals there, which MySQL answers), and a statement vouched for
		// as unchanged (tables_unchanged) never gets it. Counted as the
		// PostgreSQL router counts a heavy statement's.
		q.notePendingOlder(PGOlderKind(out.OlderCopyNote))
	}
	if out.ReadCopyTables && !out.AllTailed && out.CopyUpdatedAt != nil {
		for at := out.CopyUpdatedAt.UnixNano(); ; {
			was := q.alone.Load()
			if at <= was || q.alone.CompareAndSwap(was, at) {
				break
			}
		}
	}
	if out.AllTailed {
		for id := out.TailThroughID; ; {
			was := q.seen.Load()
			if id <= was || q.seen.CompareAndSwap(was, id) {
				break
			}
		}
		// Reading tails again: a later answer from the snapshot alone is
		// told again.
		q.toldSnapshotAlone.Store(false)
	} else if tellSnapshotAlone(q.seen.Load(), q.toldSnapshotAlone.Load(), out.ReadCopyTables, out.Phases.TailsRan) {
		// Fresh mode's own check (seenFloor) only looks at tails, so the
		// snapshot alone could go back in time on this connection with
		// nothing said. Told once; the floor stays, so the check of tails
		// still holds if fresh mode comes back.
		q.toldSnapshotAlone.Store(true)
		if out.OlderCopyNote == "" {
			out.OlderCopyNote = snapshotAloneNote
		}
	}
	out.Result.Note = out.OlderCopyNote
	if guests != nil && len(guests.read) > 0 {
		// Which other servers answered, and from when (#3928): each server
		// is copied on its own, so the answer is not one instant.
		if out.Result.Note != "" {
			out.Result.Note += " "
		}
		out.Result.Note += sqlOtherServersNote(guests.read)
	}
	out.Result.PrintNote = out.PrintNote
	return out.Result, nil
}

// sqlCopyNotLocalPortMessage is sqlCopyNotLocalMessage for a MySQL client,
// which is not in a browser.
const sqlCopyNotLocalPortMessage = "the copy for this server is only on S3; SQL on the copy needs a local copy"

// sqlEventsInS3PortMessage is sqlEventsInS3Message for a MySQL client: the
// row history it can ask for on this same connection is _diff, which reads
// the archives in S3. Kept short: clients cut an error message at 512 bytes.
const sqlEventsInS3PortMessage = "the change history for this server is on S3, so events cannot be read on this port; the tables can. " +
	"For one row's history: SELECT * FROM _diff.<table> BETWEEN '<from>' AND '<to>' WHERE <pk> = <value>. " +
	"To query the whole history, run your own DuckDB on the copy in S3 (views.sql with the change log included)"

// CopyUpdatedAt is the snapshot time the copy's tables answer from, zero
// when there is none or it cannot be read: the router's freshness input.
// One state-only view build (snapshot discovery on disk; no index read).
func (q *SQLOnCopy) CopyUpdatedAt(ctx context.Context) time.Time {
	in, err := q.s.buildViewsInput(ctx, q.b, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true})
	if err != nil {
		// The router forwards on a zero time; the operator still has to
		// learn why the copy never answers.
		slog.Warn("Engine Routing: cannot read the copy's snapshot time; statements are forwarded", "server", q.user, "err", err)
		return time.Time{}
	}
	return in.BaselineSnapshot
}

// RowCap is the port's row cap for one statement on the copy: the same
// number Run hands the worker.
func (q *SQLOnCopy) RowCap() int { return q.s.sqlPortRowCap() }

// sqlPortResultFileBytes is the largest result one statement on the port
// sends from a file (#2575): past the memory cap a routed statement's result
// is written to disk, up to this, and read to the client from there. Past it
// the copy refuses the result and MySQL answers. The disk the files alive at
// once may take is bounded on its own (sqlsandbox.Runner.reserveSpool).
const sqlPortResultFileBytes = 2 << 30

// ResultFileRoom says whether a statement's result could be sent from a file
// now (#2575): the disk has room for one. Without it the port keeps the row
// cap, so a statement whose result the copy would refuse is not run there.
func (q *SQLOnCopy) ResultFileRoom() bool {
	r, ok := q.s.sqlRunner.(interface{ SpoolRoom(int64) bool })
	return ok && r.SpoolRoom(sqlPortResultFileBytes)
}

// sqlResultFileBytes is Limits.SpoolMaxBytes for a statement run under
// sess: only one whose caller can send a result from a file gets one.
func sqlResultFileBytes(sess sqlsandbox.Session) int64 {
	if !sess.ResultToFile {
		return 0
	}
	return sqlPortResultFileBytes
}

// sqlPortBinaryMemoryBytes is how much of a prepared statement's result the
// port holds in memory before the rest goes to a file (#2575): turning rows
// in memory into the binary encoding holds them twice, plus an index per
// cell, in the process that also captures, and the port's result budget
// counts them once. Past this, the result is sent from the file.
const sqlPortBinaryMemoryBytes = 8 << 20

// sqlResultMemoryBytes is Limits.MaxResultBytes for a statement run under
// sess: 0 (the runner's) unless its caller doubles a result in memory.
func (s *Server) sqlResultMemoryBytes(sess sqlsandbox.Session) int64 {
	if !sess.ResultToFile || !sess.BinaryResult {
		return 0
	}
	if m := s.sqlLimits.MaxResultBytes; m > 0 && m < sqlPortBinaryMemoryBytes {
		return m
	}
	return sqlPortBinaryMemoryBytes
}

// DefaultSQLPortMaxRows is the port's row cap when none is configured
// (Config.SQLPortMaxRows, router --sql-port-max-rows).
const DefaultSQLPortMaxRows = 10_000

// sqlPortRowCap is the row cap of one statement on the embedded port: the
// configured one, or the default. Never zero, which runSQL would read as
// "the SQL page's cap".
func (s *Server) sqlPortRowCap() int {
	if s.sqlPortMaxRows > 0 {
		return s.sqlPortMaxRows
	}
	return DefaultSQLPortMaxRows
}

// sqlOnCopyFor decides, once per connection, whether the port can offer
// free SQL on this server: the console has a sandbox runner, and archive
// access is on. The same two gates POST /api/sql applies before it looks at
// the copy, minus the data-profile one, which a token-authenticated port has
// no profile to apply.
func (s *Server) sqlOnCopyFor(b *bundle, id string) (*SQLOnCopy, string) {
	switch {
	case s.sqlRunner == nil:
		return nil, "SQL on the copy is not enabled on this console"
	case b.noArchive:
		return nil, "archive access is disabled for this server, so its copy cannot be read"
	}
	// The name a statement's slot is taken under: one per server, so a
	// server runs one at a time, or none, so only the count of slots bounds
	// them (Config.SQLPortSharedSlots).
	user := "server:" + id
	if s.sqlPortSharedSlots {
		user = ""
	}
	return &SQLOnCopy{s: s, b: b, user: user, id: id}, ""
}

// ResolveFlashback maps a flashback connection username to its target server's
// per-source index + baseline, opening the connection lazily via connManager.
// The username selects the server by registry ID, display Name, "default"
// (the boot entry), or a server's application login (FlashbackTarget.ViaLogin);
// a login that also selects another server is ErrAmbiguousPortLogin. Returns ErrUnknownServer when the selector matches no
// selectable server — the serving layer turns that into a MySQL "no such
// database" error on the client's first query. The registry is read live, so
// servers added in the console mid-session are reachable without a restart.
func (s *Server) ResolveFlashback(ctx context.Context, selector string) (FlashbackTarget, error) {
	loginID, viaLogin, err := s.portLoginTarget(selector)
	if err != nil {
		return FlashbackTarget{}, err
	}
	id, ok := s.flashbackTarget(selector)
	switch {
	case ok && viaLogin && id != loginID:
		// portLoginMatch refuses a username that also selects another
		// server; this is the same refusal for a registry that changed
		// between the two reads.
		return FlashbackTarget{}, ErrAmbiguousPortLogin
	case !ok && viaLogin:
		id, ok = loginID, true
	}
	if !ok {
		return FlashbackTarget{}, ErrUnknownServer
	}
	tgt, err := s.flashbackTargetFor(ctx, id)
	tgt.ViaLogin = viaLogin
	return tgt, err
}

// ResolveFlashbackLogin is ResolveFlashback for a connection authenticated
// with server id's application login password: it opens the registry entry
// with exactly that id or nothing. No name, login or "default" is matched, so
// a server deleted while the client logged in can never be replaced by
// another whose name or login happens to read the same.
func (s *Server) ResolveFlashbackLogin(ctx context.Context, id string) (FlashbackTarget, error) {
	if _, ok := s.cm.reg.Get(id); !ok || id == "" {
		return FlashbackTarget{}, ErrUnknownServer
	}
	tgt, err := s.flashbackTargetFor(ctx, id)
	if err != nil {
		return FlashbackTarget{}, err
	}
	tgt.ViaLogin = true
	return tgt, nil
}

// flashbackTargetFor builds the target of the server with canonical id.
func (s *Server) flashbackTargetFor(ctx context.Context, id string) (FlashbackTarget, error) {
	b, err := s.cm.Resolve(ctx, id)
	if err != nil {
		return FlashbackTarget{}, err
	}
	dir, s3 := timeTravelBaseline(b)
	sqlOnCopy, sqlWhyNot := s.sqlOnCopyFor(b, id)
	// The generation first, the entry second: see routedConns.gen.
	forwardGen := s.routed.generation(id)
	forwardDSN, forwardRefused := s.flashbackForwardDSN(id)
	return FlashbackTarget{
		ID:              id,
		IndexDB:         b.db,
		IndexDBName:     b.dbName,
		BaselineDir:     dir,
		BaselineS3:      s3,
		FindBaseline:    portFindBaseline(b.findBaseline, b.baselineSrc, b.baselineFallbackSrc),
		BaselineBucket:  strings.HasPrefix(b.baselineFallbackSrc, "s3://"),
		PinBaseline:     pinBaselineRead(s, id),
		NoArchive:       b.noArchive,
		DefaultSchema:   s.flashbackDefaultSchema(id),
		SQL:             sqlOnCopy,
		SQLUnavailable:  sqlWhyNot,
		ForwardDSN:      forwardDSN,
		ForwardRefused:  forwardRefused,
		ForwardGen:      forwardGen,
		SourceSSL:       s.flashbackSourceSSL(id),
		LikeIgnoresCase: s.flashbackLikeIgnoresCase(id),
		TimeTravelRefusal: func() string {
			return s.timeTravelRefusal(b)
		},
	}, nil
}

// timeTravelRefusalMessage is why a server with hidden rules has no time
// travel on the port: those reads do not pass through the views.
const timeTravelRefusalMessage = "this server hides some tables and columns, so time travel on this port " +
	"(_flashback, _snapshot, _diff) is off for it; query its tables by name to read the copy"

// timeTravelRefusal is FlashbackTarget.TimeTravelRefusal for b's server:
// the rules this build cannot read refuse too, with their own reason.
func (s *Server) timeTravelRefusal(b *bundle) string {
	set, err := s.hiddenRulesFor(b)
	switch {
	case err != nil:
		return err.Error()
	case !set.Empty():
		return timeTravelRefusalMessage
	}
	return ""
}

// flashbackTarget maps a connection username to a canonical server id: a
// registry ID, a registry display Name, or "default" for the boot entry. The
// registry is read live so servers added in the UI mid-session are reachable
// without restarting the port.
func (s *Server) flashbackTarget(selector string) (string, bool) {
	if selector == "" {
		return "", false
	}
	if _, ok := s.cm.reg.Get(selector); ok {
		return selector, true // matched by id
	}
	for _, e := range s.cm.reg.List() {
		if e.Name == selector {
			return e.ID, true // matched by display name
		}
	}
	if selector == bootServerID && s.cm.bootSelectable() {
		return bootServerID, true
	}
	return "", false
}

// flashbackSourceSSL is the TLS the entry's source connection uses (its ssl_*
// fields, an empty mode meaning the default), the same value capture reads.
// An unknown id gets the default mode: nothing routes there anyway.
func (s *Server) flashbackSourceSSL(id string) config.SSL {
	entry, _ := s.cm.reg.Get(id)
	return entry.SourceSSL()
}

// flashbackLikeIgnoresCase is the LIKE switch saved for the server, false for
// an unknown id and for the boot entry, which has no switch of its own.
func (s *Server) flashbackLikeIgnoresCase(id string) bool {
	entry, ok := s.cm.reg.Get(id)
	return ok && entry.SQLLikeIgnoresCase
}

// flashbackDefaultSchema derives the source database name for a target server
// from its registry SourceDSN, for `USE`-less fully qualified queries. Empty
// for the boot entry (no registry SourceDSN) or an unparseable/absent DSN.
func (s *Server) flashbackDefaultSchema(id string) string {
	entry, ok := s.cm.reg.Get(id)
	if !ok || entry.SourceDSN == "" {
		return ""
	}
	cfg, err := drivermysql.ParseDSN(entry.SourceDSN)
	if err != nil {
		return ""
	}
	return cfg.DBName
}

// timeTravelBaseline is where time travel through the port reads a server's
// snapshots: its own location, never the local mirror SQL on the copy reads
// (#2302). Time travel runs in this process, which can reach the bucket, and
// asks for any moment the bucket covers; the mirror keeps the newest
// snapshots only.
func timeTravelBaseline(b *bundle) (dir, s3 string) {
	return splitBaselineSource(b.baselineSrc)
}

// portFindBaseline is the lookup the port hands the shim for a server with a
// local folder AND a second location (its S3 destination): find is the
// bundle's own findBaseline, which reads the folder and falls back to the
// other one, exactly as the Time-travel tab and the console's MCP do (#766).
// Nil with no second location: the shim then reads its one location itself.
//
// It exists because the folder now holds the newest N and nothing more
// (#2678): a moment older than that is in the bucket, and a port that read
// the folder alone would refuse it, on a server that has the snapshot.
//
// It adds one thing to find: a second location that could not be READ is
// said as such, naming it. find returns that failure bare, and the client
// would be told about a network error with nothing saying which bucket, or
// worse take it for "no snapshot".
func portFindBaseline(find func(context.Context, string, string, time.Time) (string, time.Time, reconstruct.StaleWarning, error),
	src, fallback string) func(context.Context, string, string, time.Time) (string, time.Time, reconstruct.StaleWarning, error) {
	if fallback == "" || find == nil {
		return nil
	}
	return func(ctx context.Context, schema, table string, at time.Time) (string, time.Time, reconstruct.StaleWarning, error) {
		path, when, stale, err := find(ctx, schema, table, at)
		if err == nil || errors.Is(err, reconstruct.ErrNoBaseline) {
			return path, when, stale, err
		}
		// A folder that holds a snapshot that old answered above; reaching
		// here, the folder had none (or could not be read) and the other
		// location failed.
		if _, _, _, lerr := reconstruct.FindBaseline(ctx, src, schema, table, at); errors.Is(lerr, reconstruct.ErrNoBaseline) {
			return "", time.Time{}, stale, fmt.Errorf(
				"the snapshot folder holds no snapshot of %s.%s at or before %s, and the snapshot location %s could not be read "+
					"(check that this process can reach it and has credentials for it): %w",
				schema, table, at.UTC().Format(time.RFC3339), fallback, err)
		}
		return path, when, stale, err
	}
}

// splitBaselineSource maps a resolved baseline source (the console bundle's
// already dir-preferred baselineSrc) onto the shim's dir/S3 config fields by
// scheme. A server with BOTH a local dir and an S3 copy gets the local dir
// here and the folder-then-bucket lookup beside it (portFindBaseline).
func splitBaselineSource(src string) (dir, s3 string) {
	if strings.HasPrefix(src, "s3://") {
		return "", src
	}
	if src != "" {
		return src, ""
	}
	return "", ""
}

package shim

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The copy hint (#3436). A <server>@copy connection takes a whole connection
// out of routing; an application or a BI tool usually has one connection
// setting for everything, so it cannot send its heavy reports to the copy
// and keep the rest routed. The hint asks for the copy one statement at a
// time:
//
//	SELECT /*+ DBTRAIL_COPY */ state, COUNT(*) FROM orders GROUP BY state
//
// On a routed connection such a statement is answered as a <server>@copy
// connection answers it (copyAlone): the copy runs it, with no EXPLAIN on
// the source and no cost rule, and a statement the copy cannot run gets the
// error that connection gets. It is never handed to MySQL: the statement
// asked for the copy, and an answer from MySQL would hide why the copy did
// not give one. What the port still asks the source is its session's
// settings (ensureSession), so the copy answers under the time zone and SQL
// mode the client set there, or the statement is refused saying which
// setting the copy does not reproduce. The age rules stay: the server's lag
// limit (max_behind_source_seconds), which the copy applies itself, and on a
// connection with a maximum copy age, that age.
//
// On a connection that does not route, the copy answers every statement
// already: the hint's comment is only taken out of the text.

// OtherServerNamer is what a FreeSQL may also answer (#3928): whether a
// statement names a table of another server of the installation, which
// only the copy can read. On a routed connection such a statement is
// answered as one that carries the copy hint: by the copy alone, with no
// EXPLAIN on the source, and refused with the reason when the copy cannot
// answer it. It is never sent to MySQL, which holds no such table.
type OtherServerNamer interface {
	NamesOtherServer(statement string) bool
}

// namesOtherServer asks the bound FreeSQL, false when it cannot say.
func (h *Handler) namesOtherServer(qstr string) bool {
	n, ok := h.freeSQL.(OtherServerNamer)
	return ok && n.NamesOtherServer(qstr)
}

// DeletedRowsNamer is what a FreeSQL may also answer (#3935): whether a
// statement reads the rows deleted from a table since a moment
// (<table>_since('2026-01-01')), which only the copy has. Answered on a
// routed connection as a statement that names another server is.
type DeletedRowsNamer interface {
	NamesDeletedRows(statement string) bool
}

func (h *Handler) namesDeletedRows(qstr string) bool {
	n, ok := h.freeSQL.(DeletedRowsNamer)
	return ok && n.NamesDeletedRows(qstr)
}

// copyHintAsked opens the refusal of a statement that carried the hint;
// otherServerAsked opens the same refusal for one that names a table of
// another server, and deletedRowsAsked for one that reads deleted rows
// (runCopyHinted).
const (
	copyHintAsked    = "this statement asked for the copy (" + readrouter.CopyHintName + "), which does not answer it: "
	deletedRowsAsked = "this statement reads the rows deleted since a moment, which only the copy has, and the copy does not answer it: "
	otherServerAsked = "this statement names a table of another server, which only the copy reads, and the copy does not answer it: "
)

// routed says the statement on its way is decided by the routing ladder: the
// connection routes, and the statement did not ask for the copy (copyAlone).
// Where the copy answers alone, false, as on a connection with no router.
func (h *Handler) routed() bool {
	return h.router != nil && !h.copyAlone
}

// copyHintRefusal is the error a statement with the hint gets when the port
// does not ask the copy for it, saying why: MySQL's "not supported" (1235),
// as for time travel on a session the port cannot read in UTC.
func copyHintRefusal(why string) error {
	return mysql.NewError(mysql.ER_NOT_SUPPORTED_YET,
		copyHintAsked+why+". The statement was not sent to MySQL.")
}

// copyHintTimeTravel is the refusal of a hint comment that holds time
// travel's hint too, on any connection: time travel is answered from the
// index, not the copy, and keeping one of the two would drop the other.
const copyHintTimeTravel = "it holds DBTRAIL_AT too, time travel's hint, which reads the index and not the copy: write one of the two"

// runCopyHinted answers a statement that carries the copy hint on a routed
// connection. qstr is the statement as the client sent it, stmt the same
// without the hint's comment (readrouter.CopyHint), which is what the copy
// runs.
//
// reason is RouteReasonCopyHint, or why a statement without the hint is the
// copy's alone: it names a table of another server (OtherServerNamer), or
// reads deleted rows (DeletedRowsNamer). Answered the same way, under its own
// reason and with refusals that say so.
func (h *Handler) runCopyHinted(currentDB, qstr, stmt string, timeTravel bool, reason RouteReason) (*mysql.Result, error) {
	asked := copyHintAsked
	switch reason {
	case RouteReasonOtherServer:
		asked = otherServerAsked
	case RouteReasonDeletedRows:
		asked = deletedRowsAsked
	}
	// Whatever happens, MySQL ran nothing of this statement: SHOW WARNINGS
	// after it is the port's, not the warnings of an earlier statement
	// MySQL answered.
	h.mu.Lock()
	h.routeLastForwarded = false
	h.mu.Unlock()
	refuse := func(err error) (*mysql.Result, error) {
		h.logger.Debug("Engine Routing: a statement that asked for the copy was refused; not forwarded", "err", err)
		h.observeRoute(RouteRefused, reason)
		var me *mysql.MyError
		if asked != copyHintAsked && errors.As(err, &me) && strings.HasPrefix(me.Message, copyHintAsked) {
			return nil, mysql.NewError(me.Code, asked+strings.TrimPrefix(me.Message, copyHintAsked))
		}
		return nil, err
	}
	if timeTravel {
		return refuse(copyHintRefusal(copyHintTimeTravel))
	}
	ctx, cancel := h.queryContext()
	defer cancel()
	// The maximum copy age, on a connection that has one: as the ladder
	// applies it (pastMaxCopyAge), except that what the ladder would hand
	// to MySQL is refused here.
	var unchangedWithin time.Duration
	tooOld := ""
	if !h.routerCfg.AnyCopyAge {
		if h.routerCfg.MaxCopyAge <= 0 {
			return refuse(copyHintRefusal("this connection sends no statement to the copy (it has no maximum copy age)"))
		}
		at := h.freeSQL.CopyUpdatedAt(ctx)
		if at.IsZero() {
			return refuse(copyHintRefusal("the copy's age is unknown, and this connection is answered from the copy only within " + h.routerCfg.MaxCopyAge.String() + " of the source"))
		}
		unchangedWithin, tooOld = h.pastMaxCopyAge(at)
	}
	if err := h.copyHintSessionRefusal(ctx, stmt); err != nil {
		return refuse(err)
	}
	// Read-your-writes: the copy does not see what the transaction changed,
	// so a transaction that may have changed something refuses it
	// (copyhinttx.go). After the session, which can be the connection's
	// first statement on the source, and so the first answer that says a
	// transaction is open (#2607).
	if why := h.copyHintTransactionRefusal(ctx); why != "" {
		return refuse(copyHintRefusal(why))
	}
	h.copyAlone = true
	defer func() { h.copyAlone = false }()
	start := time.Now()
	res, err := h.runFreeSQLRouted(currentDB, stmt, nil, false, false, false, false, "", unchangedWithin)
	var changed *sqlsandbox.MayHaveChangedError
	if errors.As(err, &changed) {
		return refuse(copyHintRefusal(tooOld + ", and " + changed.Reason))
	}
	if err != nil {
		// The error a <server>@copy connection gets for the statement.
		return refuse(err)
	}
	// Answered before observed, as on the ladder's copy rung: the serving
	// layer's Observe is what commits the copy's run as the connection's
	// last answer, and Answered names it first.
	if answered := h.routerCfg.Answered; answered != nil {
		answered(RouteCopy, reason, qstr, time.Since(start), false, false)
	}
	h.logger.Debug("Engine Routing: served by the copy, which the statement asked for")
	h.observeRoute(RouteCopy, reason)
	return res, nil
}

// copyHintSessionRefusal is nil when the copy can answer under the session
// the client has on the source, else the error the statement gets. The
// session is read back as for the ladder's copy rung (ensureSession), and
// what keeps the copy from answering there refuses here.
func (h *Handler) copyHintSessionRefusal(ctx context.Context, stmt string) error {
	rs, err := h.ensureSession(ctx)
	if err != nil {
		if readrouter.IsLost(err) {
			// The session the client had on the source is gone: the 2006
			// every command gets. A source that never let this connection
			// in holds no session of the client's, and the copy answers
			// under the port's own, as time travel does.
			if lost := h.router.Lost(); lost != nil {
				return lost
			}
			return nil
		}
		return copyHintRefusal("the session's settings on MySQL could not be read (" + shortErr(err) + "), and the copy does not answer under a guess")
	}
	why := rs.differs
	if why == "" && rs.collationBlocks(stmt) {
		why = rs.collationDiffers
	}
	if why != "" {
		return copyHintRefusal("the session on MySQL holds a setting the copy does not reproduce: " + why)
	}
	return nil
}

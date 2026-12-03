package shim

import (
	"context"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
)

// The copy hint inside a transaction (#3436). The copy does not see what an
// open transaction changed, so a statement that asked for the copy is refused
// in a transaction that may have changed something; one that has not (the
// usual case of a driver that turns autocommit off, PyMySQL or
// mysql-connector, before the application's first write) is answered by the
// copy. The copy's point in time is not the transaction's snapshot: a
// transaction that mixes reads answered by MySQL with hinted ones reads two
// points in time, as it would reading a replica.
//
// The port cannot read from MySQL whether a transaction wrote. Its transaction
// tracker (session_track_transaction_info) does, but the client library the
// port forwards with drops the tracker's data from every answer it streams,
// and the end of a result set carries it too. So the port goes by what it
// sends, and by MySQL's status flag for where a transaction ends:
//
//   - txWrote: a statement of the client's that the read-only screen
//     (readrouter.ReadOnlyRefusal) does not pass as a read or as session and
//     transaction control. That is every write, CALL, DO, DDL, LOCK TABLES, a
//     locking read (FOR UPDATE, FOR SHARE: it changes nothing, but the
//     screen does not pass it and a refusal is the safe side), INTO, an
//     executable comment, more than one statement on a line, and anything
//     the screen does not know. Marked when the statement is SENT, so one
//     that failed counts: MySQL counts it too (measured on 8.0: a duplicate-key
//     INSERT leaves the transaction marked as written).
//   - txRead: a read of the client's, or a SET. It cannot change data by its
//     text, but a stored function it calls, or a view it reads that calls
//     one, can. When a hinted statement finds it set, the port asks MySQL
//     whether this account can see any stored function or any view
//     (copyHintReadsMayWriteSQL): measured on MySQL 8.0, 8.4, 9.5 and MariaDB
//     10.11 and 11.4, an account that can call a function sees it there, and
//     one that can read a view sees the view, whoever defined it. None: the
//     read changed nothing, and the copy answers.
//
// Both are forgotten when MySQL answers a statement without
// SERVER_STATUS_IN_TRANS (autocommit on, or after COMMIT, ROLLBACK or a
// statement that commits by itself), and when a BEGIN or START TRANSACTION
// succeeds, which commits whatever was open first. They are not forgotten
// on an error, which carries no status, nor by ROLLBACK TO SAVEPOINT or
// COMMIT AND CHAIN, after which MySQL still says a transaction is open: the
// port cannot tell what a rollback to a savepoint undid, and refuses.
//
// Only the client's statements are marked (forwardInto); the port's own
// (the session read-back, the clock probe, the question above) are not.

// copyHintReadsMayWriteSQL asks MySQL whether this account can see a stored
// function or a view other than the ones the server comes with: 1 or 0.
// Everything but a procedure counts, which a read cannot call: a MariaDB
// package holds functions and is listed as a PACKAGE. The server's own are
// those in sys or mysql that its sys account defined; a function somebody
// else put there counts. The schema names are compared as bytes (CAST ... AS
// BINARY): the columns' own collation ignores case on MariaDB, and a schema
// of the client's named SYS would be taken for sys.
const copyHintReadsMayWriteSQL = "SELECT EXISTS (SELECT 1 FROM information_schema.ROUTINES WHERE ROUTINE_TYPE <> 'PROCEDURE'" +
	" AND NOT (CAST(ROUTINE_SCHEMA AS BINARY) IN ('mysql', 'sys') AND DEFINER IN ('mysql.sys@localhost', 'mariadb.sys@localhost')))" +
	" OR EXISTS (SELECT 1 FROM information_schema.VIEWS" +
	" WHERE NOT (CAST(TABLE_SCHEMA AS BINARY) IN ('mysql', 'sys') AND DEFINER IN ('mysql.sys@localhost', 'mariadb.sys@localhost')))"

// txEffect is what a client's statement on its way to the source may do to
// the transaction it runs in: change data (write), or read in a way a stored
// function or a view could turn into a change (read). Transaction control
// (BEGIN, COMMIT, ROLLBACK, SAVEPOINT, RELEASE SAVEPOINT) and USE do
// neither.
func txEffect(stmt string) (write, read bool) {
	switch readrouter.Classify(stmt) {
	case readrouter.KindWrite:
		// No need to screen it: and a bulk INSERT is the one statement
		// whose text is worth not reading again.
		return true, false
	case readrouter.KindTxnBegin, readrouter.KindTxnEnd:
		if readrouter.ReadOnlyRefusal(stmt) == "" {
			return false, false
		}
		return true, false
	}
	if readrouter.ReadOnlyRefusal(stmt) != "" {
		return true, false
	}
	switch readrouter.LeadingKeyword(stmt) {
	case "SAVEPOINT", "RELEASE", "USE":
		return false, false
	}
	return false, true
}

// noteSent records a client's statement on its way to the source (see
// txEffect). Before it is sent: a statement that fails has been tried.
func (h *Handler) noteSent(stmt string) {
	write, read := txEffect(stmt)
	if !write && !read {
		return
	}
	h.mu.Lock()
	h.txWrote = h.txWrote || write
	h.txRead = h.txRead || read
	h.mu.Unlock()
}

// noteAnswered takes in the source's answer to a client's statement that
// succeeded: when MySQL says no transaction is open, or the statement was a
// BEGIN, what the port recorded belongs to a transaction that is over.
func (h *Handler) noteAnswered(stmt string) {
	status, known := h.router.Status()
	ended := known && status&mysql.SERVER_STATUS_IN_TRANS == 0
	if !ended && !(readrouter.Classify(stmt) == readrouter.KindTxnBegin && readrouter.ReadOnlyRefusal(stmt) == "") {
		return
	}
	h.mu.Lock()
	h.txWrote, h.txRead = false, false
	h.mu.Unlock()
}

// copyHintTransactionRefusal is why a hinted statement is refused because of
// the transaction open on MySQL, or "" when the copy may answer it.
func (h *Handler) copyHintTransactionRefusal(ctx context.Context) string {
	if !h.router.InTransaction() {
		return ""
	}
	h.mu.Lock()
	wrote, read := h.txWrote, h.txRead
	h.mu.Unlock()
	const after = "; send it after COMMIT or ROLLBACK"
	switch {
	case wrote:
		return "this connection's transaction on MySQL has sent a statement that can change data, and the copy does not see the transaction's changes" + after
	case !read:
		return ""
	}
	var buf readrouter.BufferSink
	if _, err := h.router.Forward(ctx, copyHintReadsMayWriteSQL, &buf); err != nil {
		return "this connection's transaction on MySQL has run a read, and MySQL could not be asked whether a view or a stored function could have changed data in it (" +
			shortErr(err) + ")" + after
	}
	v := ""
	if len(buf.Rows) == 1 && len(buf.Rows[0]) == 1 {
		v, _ = cellText(buf.Rows[0][0])
	}
	switch strings.TrimSpace(v) {
	case "0":
		return ""
	case "1":
		return "this connection's transaction on MySQL has run a read, and this account can see views or stored functions, which can change data from inside a read; the copy would not see such a change" + after
	}
	return "this connection's transaction on MySQL has run a read, and MySQL's answer, when asked whether a view or a stored function could have changed data in it, could not be read" + after
}

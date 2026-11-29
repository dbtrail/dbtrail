package rotation

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// How long one ALTER of binlog_events may wait for the table, and how often
// it is tried (#2280).
//
// An ALTER needs the table to itself for an instant. While a statement that
// reads the table is running, MySQL makes the ALTER wait for it, and puts
// every statement that arrives meanwhile behind the ALTER: capture's INSERTs
// among them. So an ALTER that waits freezes capture for as long as the
// longest read then running still has to run, which was two minutes an hour
// in the run this was found in. With a short lock_wait_timeout the ALTER
// gives up instead, the statements behind it go through, and it is tried
// again after a pause that lets them. A table still busy after the last
// attempt is left for the next cycle.
//
// Variables so a test can shorten them. lock_wait_timeout is whole seconds.
var (
	ddlLockWait     = 2 * time.Second
	ddlLockAttempts = 5
	ddlLockPause    = 3 * time.Second
)

// errTableBusy: the ALTER never got the table within its attempts. Nothing
// was changed. What held the table is not known here: a running statement,
// or a transaction left open after reading or writing it.
var errTableBusy = errors.New("binlog_events was in use every time the statement was tried")

// errChangedWhileWaiting: a partition that matched its archive when its drop
// began no longer did at a later check: one made with the table locked right
// before the DROP, or one before a retry.
var errChangedWhileWaiting = errors.New("the partition no longer holds what its archive holds")

// alterBinlogEvents runs one ALTER of binlog_events without letting it wait
// in front of capture: see ddlLockWait. It returns errTableBusy (wrapped)
// when the table was in use at every attempt, ctx's error when ctx ended
// between attempts, and any other error of the statement as it is.
//
// stillSafe, when not nil, runs before every attempt after the first and its
// error ends the retries: a caller that checked something before the ALTER
// checks it again, because the pause lets other statements change the table.
// It runs before the ALTER asks for the table, so it narrows the time in
// which the table can change unseen and does not close it: a caller whose
// check must hold at the moment of the ALTER uses dropUnderTableLock.
func alterBinlogEvents(ctx context.Context, db *sql.DB, q string, stillSafe func(context.Context) error) error {
	return retryOnLockWait(ctx, db, stillSafe, func() error { return alterOnce(ctx, db, q) })
}

// retryOnLockWait runs attempt up to ddlLockAttempts times, pausing
// ddlLockPause between them, for as long as it fails with a lock wait
// timeout. stillSafe is as in alterBinlogEvents.
func retryOnLockWait(ctx context.Context, db *sql.DB, stillSafe func(context.Context) error, attempt func() error) error {
	for n := 1; ; n++ {
		if n > 1 && stillSafe != nil {
			if err := stillSafe(ctx); err != nil {
				return err
			}
		}
		err := attempt()
		if err == nil || !(isLockWaitTimeout(err) || errors.Is(err, errLockInterrupted)) {
			return err
		}
		if n >= ddlLockAttempts {
			return fmt.Errorf("%w (%d attempts, %s each): %v%s", errTableBusy, ddlLockAttempts, ddlLockWait, err, typeIndexBuildNote(ctx, db))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(ddlLockPause):
		}
	}
}

// alterOnce runs q on a connection of its own whose lock_wait_timeout is
// ddlLockWait, and does not give that connection back to the pool: the
// setting is the session's, and the next statement to borrow the connection
// would wait under it.
func alterOnce(ctx context.Context, db *sql.DB, q string) error {
	conn, err := lockWaitConn(ctx, db)
	if err != nil {
		return err
	}
	defer discardConn(conn)
	_, err = conn.ExecContext(ctx, q)
	return err
}

// lockWaitConn takes a connection of its own out of the pool and sets its
// lock_wait_timeout to ddlLockWait. The caller ends it with discardConn.
func lockWaitConn(ctx context.Context, db *sql.DB) (*sql.Conn, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	secs := max(1, int(ddlLockWait/time.Second))
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", secs)); err != nil {
		discardConn(conn)
		return nil, fmt.Errorf("set lock_wait_timeout: %w", err)
	}
	return conn, nil
}

// discardConn closes conn for good instead of giving it back to the pool:
// its session settings, and any table lock it still holds, end with it.
func discardConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

// The check that runs while dropUnderTableLock holds binlog_events is bounded:
// every write to the table, capture's included, waits for it. The server stops
// the statement at the bound (a cancelled context would only close the
// socket, and the server would finish the statement with the lock still
// held). The bound is twice what the same check took just before without the
// lock, and at least lockedCheckFloor and at most lockedCheckCeiling: a
// partition too large to count in lockedCheckFloor is still dropped, and no
// count holds capture up for more than lockedCheckCeiling. Variables so a
// test can shorten them.
var (
	lockedCheckFloor   = 10 * time.Second
	lockedCheckCeiling = 60 * time.Second
)

// lockedCheckLimit is the bound for a check whose unlocked run took took.
// Whole seconds from one second up, so the bound reads plainly where it is
// printed.
func lockedCheckLimit(took time.Duration) time.Duration {
	limit := min(max(2*took, lockedCheckFloor), lockedCheckCeiling)
	if limit >= time.Second {
		limit = limit.Round(time.Second)
	}
	return limit
}

// errLockedCheckTooSlow: the check that runs with the table locked passed its
// bound. Nothing was dropped.
var errLockedCheckTooSlow = errors.New("the last check before the drop took too long with the table locked")

// errLockedCheckStopped: the check that runs with the table locked was
// stopped before its bound, by a KILL QUERY or a server shutting down.
// Nothing was dropped.
var errLockedCheckStopped = errors.New("the last check before the drop was stopped before its time limit")

// errTableLockRefused: the index server refused to lock binlog_events: the
// index account lacks the LOCK TABLES privilege, or the server does not
// allow the statement (see lockRefused).
var errTableLockRefused = errors.New("the index server refused to lock binlog_events")

// errLockInterrupted: the lock request ended on an error that says nothing
// about the table or the account (a deadlock, a KILL QUERY): it is tried
// again like a lock wait timeout.
var errLockInterrupted = errors.New("the request to lock binlog_events was interrupted")

// lockRefused reports whether err, from LOCK TABLES, means the server will
// not lock the table for this account at all, so asking again is useless:
// a missing privilege (1044 database, 1142 table, 1227 global), a statement
// the server does not support (1235), or a Percona XtraDB Cluster in
// pxc_strict_mode=ENFORCING, which refuses LOCK TABLES with a generic 1105
// that names the mode. Every other error is not a refusal.
func lockRefused(err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044, 1142, 1227, 1235:
		return true
	case 1105:
		return strings.Contains(me.Message, "pxc_strict_mode")
	}
	return false
}

// lockInterrupted reports whether err, from LOCK TABLES, is one to try
// again: a deadlock (1213) or the statement killed while it waited (1317).
func lockInterrupted(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1317)
}

// lockedCheckFailure names why the check made with the table locked failed,
// when the server stopped it: errLockedCheckTooSlow when it ran to limit
// (3024, or a 1317 at the limit, which is what 8.0 returns for a COUNT(*)
// it reads with a parallel scan), errLockedCheckStopped when a 1317 came
// before it. nil when err is not the server stopping the statement.
func lockedCheckFailure(err error, took, limit time.Duration) error {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return nil
	}
	switch {
	case me.Number == 3024, me.Number == 1317 && took >= limit*9/10:
		return fmt.Errorf("%w (%s): %v", errLockedCheckTooSlow, limit, err)
	case me.Number == 1317:
		return fmt.Errorf("%w (after %s of %s): %v", errLockedCheckStopped, took.Round(time.Millisecond), limit, err)
	}
	return nil
}

// dropUnderTableLock runs q, an ALTER of binlog_events in database dbName,
// right after check approves the table, with no write to the table possible
// in between: one connection locks the table for writing, runs check on that
// connection, runs q, and ends.
//
// This is what closes the gap a check run before the ALTER leaves open
// (alterBinlogEvents). Between the end of such a check and the moment the
// ALTER holds the table, a write can commit: an INSERT that runs then, or a
// transaction that was already open, whose rows a check cannot see, and that
// commits while the ALTER waits for it. The lock request waits for that
// transaction the same way, and the check then sees its rows.
//
// The lock is asked for like an ALTER (ddlLockWait, ddlLockAttempts, and
// stillSafe before each retry), and a deadlock or a KILL of the request is
// tried again the same way. While the lock is held, every statement on the
// table, reads included, waits for check and q, so check gets limit, which
// it must pass to the server (limitedSelectHint): a check that the server
// stops ends the attempts with errLockedCheckTooSlow or
// errLockedCheckStopped, and nothing is dropped.
//
// A refusal of the lock (lockRefused) ends with errTableLockRefused before
// anything is changed. Any other error is returned as it is.
func dropUnderTableLock(ctx context.Context, db *sql.DB, dbName, q string, stillSafe func(context.Context) error, limit time.Duration, check func(context.Context, *sql.Conn, time.Duration) error) error {
	return retryOnLockWait(ctx, db, stillSafe, func() error {
		conn, err := lockWaitConn(ctx, db)
		if err != nil {
			return err
		}
		defer discardConn(conn)
		if beforeTableLock != nil {
			beforeTableLock()
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("LOCK TABLES `%s`.`binlog_events` WRITE", dbName)); err != nil {
			switch {
			case lockRefused(err):
				return fmt.Errorf("%w: %v", errTableLockRefused, err)
			case lockInterrupted(err):
				return fmt.Errorf("%w: %v", errLockInterrupted, err)
			}
			return err
		}
		start := time.Now()
		if err := check(ctx, conn, limit); err != nil {
			if stopped := lockedCheckFailure(err, time.Since(start), limit); stopped != nil {
				return stopped
			}
			return err
		}
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return err
		}
		// The partition is gone. An UNLOCK that fails changes nothing: the
		// connection is discarded, and the lock ends with it.
		if err := unlockTables(ctx, conn); err != nil {
			slog.Debug("rotation: UNLOCK TABLES after the drop failed; the connection is discarded, which releases the lock", "error", err)
		}
		return nil
	})
}

// unlockTables releases the table lock of conn. A variable so a test can
// make it fail.
var unlockTables = func(ctx context.Context, conn *sql.Conn) error {
	_, err := conn.ExecContext(ctx, "UNLOCK TABLES")
	return err
}

// beforeTableLock runs right before dropUnderTableLock asks for the table:
// a seam for tests that write to the partition between the last check made
// without the lock and the one made with it. Nil in production.
var beforeTableLock func()

// limitedSelectHint is the hint that makes the server stop a SELECT after
// limit. It goes right after the SELECT keyword.
func limitedSelectHint(limit time.Duration) string {
	return fmt.Sprintf("/*+ MAX_EXECUTION_TIME(%d) */", max(1, limit.Milliseconds()))
}

// isLockWaitTimeout reports whether err is MySQL's 1205, which is what a
// statement gets when lock_wait_timeout ends its wait for a metadata lock.
func isLockWaitTimeout(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1205
}

// typeIndexBuildNote names an idx_type_lookup build the server is running on
// this index, the one cause of a busy table that lasts for minutes on
// purpose: the online build holds binlog_events for its whole run, so every
// rotation statement meanwhile gives up. "" when there is none, or when it
// cannot tell (the busy error stands on its own).
func typeIndexBuildNote(ctx context.Context, db *sql.DB) string {
	id, secs, found, err := indexer.TypeIndexBuildRunning(ctx, db)
	if err != nil || !found {
		return ""
	}
	note := fmt.Sprintf("; the online build of index %s (thread %d, running for %s) holds the table, and rotation resumes after it",
		indexer.TypeIndexName, id, time.Duration(secs)*time.Second)
	var hours sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT FLOOR((MAX(CAST(PARTITION_DESCRIPTION AS SIGNED)) - TO_SECONDS(UTC_TIMESTAMP())) / 3600)
		FROM information_schema.PARTITIONS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'binlog_events' AND PARTITION_DESCRIPTION <> 'MAXVALUE'`).Scan(&hours); err == nil && hours.Valid {
		note += fmt.Sprintf("; the partitions ahead cover about %d more hour(s) before rows land in p_future", max(hours.Int64, 0))
	}
	return note
}

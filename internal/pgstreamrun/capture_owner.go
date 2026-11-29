package pgstreamrun

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// The capture owner (#3114): which run of a PostgreSQL capture may save the
// position. Each run of One claims the index's capture_owner row with a token
// of its own before it reads the saved position, and every save checks that
// token, so a save that a run sent before another one started, and that
// reached the index only after, is refused instead of applied.
//
// Without it, that late save was the one write the capture lock cannot stop:
// the new run had read the older position, removed what the index held past
// it, and was indexing it again; the late, higher position then made the run
// after it resume past changes that were neither in the index nor sent again.
// The MySQL capture has no equivalent: it narrows the same window with the
// lock's takeover delay (consoleapp.captureLockTakeoverDelay), which does not
// close it.
//
// The token lives in its own table (indexer's capture_owner), not in
// stream_state: a first run has no stream_state row yet, and a late save that
// inserts it must be refused as well. Claiming does not touch stream_state, so
// its readers see the same row they did.
//
// The start's cleanup is fenced the same way (deleteEventsPastCheckpointPG):
// a run whose cleanup reached the index only after a newer run had claimed
// the capture, indexed past the position and acknowledged that to the slot,
// would otherwise remove rows PostgreSQL never sends again.
//
// Rows are not fenced. A batch of rows that an earlier run sent and
// that reaches the index after the new run's start cleanup stays, a duplicate:
// gating every batch on this row would put the row lock and two more round
// trips into the index writer the MySQL capture shares, and a long index
// transaction would hold the row against the next run's claim.

// errCaptureOwnerChanged: another run claimed the capture after this one, so
// this one saves nothing more and acknowledges nothing to the slot.
var errCaptureOwnerChanged = errors.New("pgstreamrun: another capture run took over this index since this one started, so this one stops without saving its position; the run that holds it now resumes from the last position saved")

// ownerLockWaitSeconds is how long a claim, a save or a start cleanup waits
// for the owner row in one try (the session's innodb_lock_wait_timeout while
// it does). The row is held for long only by a start cleanup, whose DELETE can
// read the whole table, and that cleanup can itself be waiting on the rows of
// an index transaction that an earlier run keeps open while it saves. Were
// that save to wait on the owner row with the server's default (50 s), the two
// would wait on each other through two connections of the earlier run, a wait
// the server does not see as a deadlock, until both timed out and the new run
// failed to start.
const ownerLockWaitSeconds = 5

// mysqlErrLockWaitTimeout is ER_LOCK_WAIT_TIMEOUT.
const mysqlErrLockWaitTimeout = 1205

func isLockWaitTimeout(err error) bool {
	var my *drivermysql.MySQLError
	return errors.As(err, &my) && my.Number == mysqlErrLockWaitTimeout
}

// ownerBusyError: a save or a start cleanup found the owner row held for
// longer than ownerLockWaitSeconds, which only another run's start cleanup
// does, so it is handled as errCaptureOwnerChanged (errors.Is matches both).
type ownerBusyError struct{ err error }

// Error is plain words, as the console shows it; the lock wait error stays
// reachable through Unwrap.
func (e *ownerBusyError) Error() string {
	return fmt.Sprintf("pgstreamrun: another capture run is starting on this index and kept the capture for more than %d seconds, so this one stops without saving its position; "+
		"the run that holds the capture now resumes from the last position saved", ownerLockWaitSeconds)
}

func (e *ownerBusyError) Unwrap() []error { return []error{errCaptureOwnerChanged, e.err} }

// claimCaptureOwner makes a new token the owner. It waits for a save holding
// the row to commit, so the position read after it is the newest one saved,
// and from then on a save by any earlier run changes nothing.
func claimCaptureOwner(ctx context.Context, db *sql.DB) (string, error) {
	return claimCaptureOwnerWaiting(ctx, db, nil)
}

// claimCaptureOwnerWaiting is claimCaptureOwner, and while another run's start
// cleanup holds the owner row it tries again, for as long as ctx lives:
// waiting(true) when it starts waiting, waiting(false) once it claimed after
// a wait. A failed try changes nothing (the claim is one statement).
func claimCaptureOwnerWaiting(ctx context.Context, db *sql.DB, waiting func(bool)) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("pgstreamrun: make a capture owner token: %w", err)
	}
	token := hex.EncodeToString(b[:])
	waited := false
	for {
		err := claimOnce(ctx, db, token)
		if err == nil {
			if waited && waiting != nil {
				waiting(false)
			}
			return token, nil
		}
		if !isLockWaitTimeout(err) || ctx.Err() != nil {
			if ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			return "", fmt.Errorf("pgstreamrun: claim the capture: %w", err)
		}
		if !waited && waiting != nil {
			waiting(true)
		}
		waited = true
	}
}

// claimOnce is one try of the claim, on a connection of its own so the short
// lock wait stays on it; the connection is discarded after.
func claimOnce(ctx context.Context, db *sql.DB, token string) error {
	wctx, cancel := context.WithTimeout(ctx, indexer.WriteTimeout)
	defer cancel()
	conn, err := db.Conn(wctx)
	if err != nil {
		return err
	}
	defer dropConn(conn)
	if _, err := conn.ExecContext(wctx, fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", ownerLockWaitSeconds)); err != nil {
		return err
	}
	_, err = conn.ExecContext(wctx, `INSERT INTO capture_owner (id, owner, claimed_at) VALUES (1, ?, UTC_TIMESTAMP(6))
		ON DUPLICATE KEY UPDATE owner = VALUES(owner), claimed_at = VALUES(claimed_at)`, token)
	return err
}

// ownedSaveIdleSeconds is the wait_timeout of the connection a save holds the
// owner row on, as for the index writer's transactions (indexer.Begin): a
// connection the network cut is ended by the server soon, not after eight
// hours during which the next run's claim would wait on the row.
const ownedSaveIdleSeconds = 300

// saveOwned runs one position write while token owns the capture, in one index
// transaction that holds the owner row (SELECT ... FOR UPDATE) from the check
// to the COMMIT. A locking read sees the newest committed owner under any
// isolation level, and a claim, which updates the same row, waits for the
// COMMIT: either the claim comes first and this save is refused, or this save
// commits first and the claiming run reads its position. A plain read inside
// the write (INSERT ... SELECT) would be a snapshot under READ COMMITTED, and
// would not wait for a claim that is about to commit.
func saveOwned(db *sql.DB, token, stmt string, args ...any) error {
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	return withOwner(ctx, db, token, "owned", "save the position", func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, stmt, args...)
		return err
	})
}

// withOwner runs work in one index transaction that holds the capture owner
// row from the check that token owns it to the COMMIT, and returns
// errCaptureOwnerChanged, having written nothing, when another run claimed
// the capture since. what names the write in its errors; step is the
// beforeWrite step, run once the row is held.
//
// Nothing is locked before the owner row, and work locks only stream_state or
// binlog_events after it. A claim locks the owner row alone and the index
// writer never locks it, so no two writers take these locks in opposite
// orders. One run's own connections can still wait on each other through
// another run (ownerLockWaitSeconds): the owner row is waited for at most that
// long, and a wait that runs out is handled as the capture taken over
// (ownerBusyError), so the earlier run gives up and releases its rows.
func withOwner(ctx context.Context, db *sql.DB, token, step, what string, work func(conn *sql.Conn) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("pgstreamrun: open a connection to %s: %w", what, err)
	}
	done := false
	defer func() {
		if !done {
			dropConn(conn)
		}
	}()
	// The session's own values are kept and put back, not the server's: a
	// DSN may set either (go-sql-driver sends its unknown parameters as
	// SET), and the connection goes back to the pool after.
	for _, q := range []string{
		"SET @bt_owner_wait = @@SESSION.wait_timeout, @bt_owner_lock_wait = @@SESSION.innodb_lock_wait_timeout",
		fmt.Sprintf("SET SESSION wait_timeout = %d, innodb_lock_wait_timeout = %d", ownedSaveIdleSeconds, ownerLockWaitSeconds),
		"START TRANSACTION",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("pgstreamrun: start the transaction to %s: %w", what, err)
		}
	}
	var owner string
	err = conn.QueryRowContext(ctx, `SELECT owner FROM capture_owner WHERE id = 1 FOR UPDATE`).Scan(&owner)
	switch {
	case errors.Is(err, sql.ErrNoRows), err == nil && owner != token:
		return errCaptureOwnerChanged // the deferred drop rolls back
	case isLockWaitTimeout(err):
		return &ownerBusyError{err: err}
	case err != nil:
		return fmt.Errorf("pgstreamrun: read the capture owner: %w", err)
	}
	// The short wait was for the owner row only: work waits on its own rows
	// as any index write does.
	if _, err := conn.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout = @bt_owner_lock_wait"); err != nil {
		return fmt.Errorf("pgstreamrun: start the transaction to %s: %w", what, err)
	}
	if beforeWrite != nil {
		beforeWrite(step)
	}
	if err := work(conn); err != nil {
		return err
	}
	// A COMMIT that times out is ambiguous, as for any index write: the
	// stream stops, and the next start reads whichever position is there.
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("pgstreamrun: commit the transaction to %s: %w", what, err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION wait_timeout = @bt_owner_wait"); err != nil {
		return nil // committed; the deferred drop only discards the connection
	}
	done = true
	return conn.Close()
}

// dropConn closes conn's underlying connection instead of returning it to the
// pool, which also rolls back a transaction left open on it: a pooled
// connection inside a transaction would swallow the next writer's statements.
// As indexer's discard.
func dropConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

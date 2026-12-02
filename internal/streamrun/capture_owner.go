package streamrun

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// The capture owner (#3393): which run of a MySQL capture may save the
// position. The same fence the PostgreSQL capture uses (pgstreamrun's
// capture_owner.go, #3360), kept as a twin here so neither capture's code
// changes the other's behavior.
//
// Each run claims the index's capture_owner row with a token of its own
// before it reads the saved position, and every checkpoint save and the
// resume cleanup check that token in one index transaction that holds the row.
// A run that lost the capture without noticing yet (its lock connection cut,
// a pause across the handover, a takeover under another MySQL user that the
// look in cleanupwait.go does not see) cannot overwrite the new run's position
// or remove the rows it indexed: its write is refused and it stops with
// ErrCaptureOwnerChanged.
//
// Rows are not fenced, as in the PostgreSQL capture: a batch that an earlier
// run commits after the new run's resume cleanup stays, a duplicate. A batch
// already sent (executing, or committed before the cleanup) is not: the
// cleanup DELETE waits for its row locks and removes it, and the earlier run's
// next save is refused.

// ErrCaptureOwnerChanged: another run claimed the capture after this one, so
// this one saves nothing more and removes nothing. Callers that hold a capture
// lock handle it as a lost lock: wait for the lock again, never restart at
// once, which would claim the capture back from the run that holds it.
var ErrCaptureOwnerChanged = errors.New("another capture run took over this index since this one started, so this one stops without saving its position; the run that holds it now resumes from the last position saved")

// ownerLockWaitSeconds is how long a claim, a save or a cleanup waits for the
// owner row in one try. Only a resume cleanup holds the row for long, and
// that cleanup can itself wait on the rows of an index transaction an earlier
// run keeps open while it saves; with the server's default wait (50 s) the two
// would wait on each other through two connections of the earlier run, which
// the server does not see as a deadlock.
const ownerLockWaitSeconds = 5

// ownedSaveIdleSeconds is the wait_timeout of the connection that holds the
// owner row, so a connection the network cut is ended by the server soon, not
// after eight hours during which the next run's claim waits on the row.
const ownedSaveIdleSeconds = 300

func isLockWaitTimeout(err error) bool {
	var my *drivermysql.MySQLError
	return errors.As(err, &my) && my.Number == mysqlErrLockWaitTimeout
}

// ownerBusyError: a save or a cleanup found the owner row held for longer
// than ownerLockWaitSeconds: another run's resume cleanup holds it, or the
// index server is not answering. Handled as ErrCaptureOwnerChanged
// (errors.Is matches both).
type ownerBusyError struct{ err error }

func (e *ownerBusyError) Error() string {
	return fmt.Sprintf("another capture run is starting on this index and kept the capture for more than %d seconds, or the index database is not responding, so this one stops without saving its position; "+
		"the run that holds the capture now resumes from the last position saved", ownerLockWaitSeconds)
}

func (e *ownerBusyError) Unwrap() []error { return []error{ErrCaptureOwnerChanged, e.err} }

// ownerStep, when a test sets it, runs inside withOwner: "check" before the
// owner row is read, "held" once it is held and before the write.
var ownerStep func(step string)

// claimCaptureOwner makes a new token the owner. It waits for a save or a
// cleanup holding the row to commit, so the position read after it is the
// newest one saved, and from then on a save by any earlier run changes
// nothing. While another run's cleanup holds the row it tries again, for as
// long as ctx lives (a failed try changes nothing: the claim is one statement).
//
// The table is created here when missing: an index created before it existed
// gets it from its first MySQL capture start.
func claimCaptureOwner(ctx context.Context, db *sql.DB) (string, error) {
	if err := indexer.EnsureCaptureOwnerTable(ctx, db); err != nil {
		return "", fmt.Errorf("claim the capture: %w", err)
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("make a capture owner token: %w", err)
	}
	token := hex.EncodeToString(b[:])
	waited := false
	for {
		err := claimOnce(ctx, db, token)
		if err == nil {
			return token, nil
		}
		if !isLockWaitTimeout(err) || ctx.Err() != nil {
			if ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			return "", fmt.Errorf("claim the capture: %w", err)
		}
		if !waited {
			slog.Info("waiting for another capture run's write on the index to finish before taking over the capture")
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

// withOwner runs work in one index transaction that holds the capture owner
// row (SELECT ... FOR UPDATE) from the check that token owns it to the
// COMMIT, and returns ErrCaptureOwnerChanged, having written nothing, when
// another run claimed the capture since. A claim updates the same row, so it
// waits for the COMMIT: either the claim comes first and this write is
// refused, or this write commits first and the claiming run reads it.
//
// Nothing is locked before the owner row, and work locks only stream_state or
// binlog_events after it; a claim locks the owner row alone and the index
// writer never locks it, so no two writers take these locks in opposite
// orders. A wait for the owner row that runs out is handled as the capture
// taken over (ownerBusyError).
func withOwner(ctx context.Context, db *sql.DB, token, what string, work func(conn *sql.Conn) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("open a connection to %s: %w", what, err)
	}
	done := false
	defer func() {
		if !done {
			dropConn(conn)
		}
	}()
	// The session's own values are kept and put back: a DSN may set either,
	// and the connection goes back to the pool after.
	for _, q := range []string{
		"SET @bt_owner_wait = @@SESSION.wait_timeout, @bt_owner_lock_wait = @@SESSION.innodb_lock_wait_timeout",
		fmt.Sprintf("SET SESSION wait_timeout = %d, innodb_lock_wait_timeout = %d", ownedSaveIdleSeconds, ownerLockWaitSeconds),
		"START TRANSACTION",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("start the transaction to %s: %w", what, err)
		}
	}
	if ownerStep != nil {
		ownerStep("check")
	}
	var owner string
	err = conn.QueryRowContext(ctx, `SELECT owner FROM capture_owner WHERE id = 1 FOR UPDATE`).Scan(&owner)
	switch {
	case errors.Is(err, sql.ErrNoRows), err == nil && owner != token:
		return ErrCaptureOwnerChanged // the deferred drop rolls back
	case isLockWaitTimeout(err):
		return &ownerBusyError{err: err}
	case err != nil:
		return fmt.Errorf("read the capture owner to %s: %w", what, err)
	}
	// The short wait was for the owner row only: work waits on its own rows
	// as any index write does.
	if _, err := conn.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout = @bt_owner_lock_wait"); err != nil {
		return fmt.Errorf("start the transaction to %s: %w", what, err)
	}
	if ownerStep != nil {
		ownerStep("held")
	}
	if err := work(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit the transaction to %s: %w", what, err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION wait_timeout = @bt_owner_wait"); err != nil {
		return nil // committed; the deferred drop only discards the connection
	}
	done = true
	return conn.Close()
}

// indexExecer is what the resume cleanup runs its statements on: the pool
// (*sql.DB) or the owner's transaction (*sql.Conn).
type indexExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// cleanupOwned runs a resume cleanup while owner owns the capture, in the
// transaction that holds the owner row (withOwner). It runs without a
// deadline and is not cut by the run's context, as the cleanup always ran
// (#1690: it can take many minutes; a cut DELETE keeps running in MySQL).
func cleanupOwned(db *sql.DB, owner string, cleanup func(ex indexExecer) (int64, error)) (int64, error) {
	var n int64
	err := withOwner(context.Background(), db, owner, "clean up the index past the checkpoint", func(conn *sql.Conn) error {
		var err error
		n, err = cleanup(conn)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// ownedCleanupFailure is the error One returns when a fenced cleanup fails. A
// capture taken over is returned as it is, never tagged
// ErrResumeCleanupLockWait (an ownerBusyError carries the server's lock wait
// error too): that tag restarts the main source of `watch`, whose new run
// would claim the capture back from the run that holds it.
func ownedCleanupFailure(err error) error {
	if errors.Is(err, ErrCaptureOwnerChanged) {
		return err
	}
	return resumeCleanupFailure(err)
}

// dropConn closes conn's underlying connection instead of returning it to the
// pool, which also rolls back a transaction left open on it.
func dropConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

// claimAndLoad claims the capture, then reads the saved checkpoint, in that
// order: read before the claim, a save an earlier run sent could land in
// between, and the resume would clean up past an older position than the
// one that wins.
func claimAndLoad(ctx context.Context, db *sql.DB) (owner string, saved *streamState, err error) {
	owner, err = claimCaptureOwner(ctx, db)
	if err != nil {
		return "", nil, err
	}
	saved, err = loadStreamState(db)
	if err != nil {
		return "", nil, fmt.Errorf("failed to load stream state: %w", err)
	}
	return owner, saved, nil
}

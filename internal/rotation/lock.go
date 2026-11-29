package rotation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// The rotation lock serializes every process that rotates one index
// database: the built-in loop of `watch`/`up`/`bintrail-pg stream`, an
// operator's `rotate` (one-shot or --daemon), and `archive reconcile
// --repair/--prune`. Before it, two of them could interleave on the same
// partitions: both archive one partition to the same staging file, one
// re-archives it while the other uploads, and the other then drops the
// partition against an S3 object that holds fewer rows than the index did.
//
// Scope: one lock per index DATABASE, not per database and bintrail_id.
// What a rotation destroys, a partition of binlog_events, belongs to the
// database; every source archiving into it shares that table, the
// pending-upload guard reads every source's rows, and the drop-only
// rotations carry no bintrail_id at all.
//
// It is a MySQL named lock (GET_LOCK) held on one dedicated connection for
// the whole cycle. MySQL frees it when that connection closes, so a rotator
// that dies leaves nothing to clean up. GET_LOCK needs no privilege.
//
// A holder whose connection died no longer holds the lock, and does not
// know it until it asks: every destructive step of a cycle (each DROP
// PARTITION, discarding a stale archive, an S3 upload) asks first, on the
// lock's own connection, and the cycle stops with ErrLockLost when the
// answer is not "this session". What this cannot close is a step already
// running when the connection dies: an upload in flight completes.

// rotationLockPrefix starts every rotation lock name. With the 40 hex
// characters of the hash the name is 56 characters; MySQL refuses a lock
// name over 64.
const rotationLockPrefix = "bintrail_rotate_"

// LockName is the name of the rotation lock of index database dbName. The
// database name is lowercased before it is hashed: on a server with
// lower_case_table_names=1 or 2, "Idx" and "idx" are the same database and
// must share a lock. On a server that tells them apart the two databases
// share one lock too, which only makes them wait for each other.
func LockName(dbName string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(dbName)))
	return rotationLockPrefix + hex.EncodeToString(sum[:])[:40]
}

// ErrBusy: another session holds the rotation lock. Returned (wrapped in a
// *BusyError) by AcquireLock and by Perform.
var ErrBusy = errors.New("another rotation of this index is running")

// ErrLockLost: the cycle's lock connection no longer holds the lock (the
// connection died or was killed), so the cycle stopped before its next
// destructive step. Another rotator may hold the lock by now.
var ErrLockLost = errors.New("the index's rotation lock was lost (its connection ended, or another session holds it now); stopped before the next change")

// BusyError is ErrBusy with what is known about the holder.
type BusyError struct {
	DBName string
	Lock   string
	// HolderID is the holder's connection id on the index server; 0 when the lock was
	// freed between the attempt and the question.
	HolderID int64
	// Holder describes the holder's session (user, host, how long in its
	// current state) when the processlist shows it; "" when this account
	// cannot see that session.
	Holder string
	// Waited is how long this attempt waited before giving up.
	Waited time.Duration
}

func (e *BusyError) Error() string {
	who := "another session"
	if e.HolderID != 0 {
		who = fmt.Sprintf("index connection %d", e.HolderID)
		if e.Holder != "" {
			who += " (" + e.Holder + ")"
		}
	}
	waited := ""
	if e.Waited > 0 {
		waited = fmt.Sprintf(" after waiting %s", e.Waited.Round(time.Second))
	}
	return fmt.Sprintf("another rotation or archive repair of index database %q is running: %s holds the rotation lock %s; gave up%s, nothing was changed",
		e.DBName, who, e.Lock, waited)
}

func (e *BusyError) Is(target error) bool { return target == ErrBusy }

// Tunables, variables so tests can shorten them.
var (
	// lockPoll is how often a waiting rotator asks again. Each ask is
	// GET_LOCK(name, 0), which never queues on the server: a wait that is
	// given up leaves no session behind that could still win the lock.
	lockPoll = 2 * time.Second
	// lockCheckTimeout bounds one "do I still hold it" question. A question
	// that does not answer counts as a lost lock: the cycle stops, which is
	// what the step after it would have done against an index that hangs.
	lockCheckTimeout = 30 * time.Second
)

// lockReleaseTimeout bounds the RELEASE_LOCK at the end of a cycle.
const lockReleaseTimeout = 5 * time.Second

// lockSessionWaitTimeout is MySQL's maximum wait_timeout (one year). The
// lock connection sits idle while a partition is archived and uploaded,
// which can take minutes; a server with a short wait_timeout would end the
// session, and with it the lock, in the middle of every long cycle.
const lockSessionWaitTimeout = 31536000

// Lock is a held rotation lock.
type Lock struct {
	name   string
	dbName string
	conn   *sql.Conn
}

// AcquireLock takes the rotation lock of dbName on a connection of db's
// pool that it keeps for itself. wait 0 makes one attempt; a positive wait
// asks again every lockPoll until that much time has passed. A lock held by
// another session past the wait is a *BusyError (errors.Is ErrBusy). Any
// other error means the index could not be asked.
func AcquireLock(ctx context.Context, db *sql.DB, dbName string, wait time.Duration) (*Lock, error) {
	if dbName == "" {
		return nil, errors.New("rotation lock: no index database name")
	}
	name := LockName(dbName)
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect for the rotation lock: %w", err)
	}
	l := &Lock{name: name, dbName: dbName, conn: conn}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION wait_timeout = %d", lockSessionWaitTimeout)); err != nil {
		l.discard()
		return nil, fmt.Errorf("raise the rotation lock session's wait_timeout: %w", err)
	}
	start := time.Now()
	for {
		// NULL is an error inside GET_LOCK (out of memory, the thread
		// killed): not held, and not "someone else has it" either.
		var got sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", name).Scan(&got); err != nil {
			l.discard()
			return nil, fmt.Errorf("acquire the rotation lock %s: %w", name, err)
		}
		if !got.Valid {
			l.discard()
			return nil, fmt.Errorf("acquire the rotation lock %s: the server returned NULL", name)
		}
		if got.Int64 == 1 {
			return l, nil
		}
		if waited := time.Since(start); waited >= wait {
			busy := l.busyError(ctx, waited)
			l.discard()
			return nil, busy
		}
		select {
		case <-ctx.Done():
			l.discard()
			return nil, ctx.Err()
		case <-time.After(min(lockPoll, max(wait-time.Since(start), time.Millisecond))):
		}
	}
}

// busyError asks who holds the lock. Best effort: the processlist shows
// another account's sessions only to an account with PROCESS, and the
// holder may have released the lock since.
func (l *Lock) busyError(ctx context.Context, waited time.Duration) *BusyError {
	e := &BusyError{DBName: l.dbName, Lock: l.name}
	if wait := waited.Round(time.Second); wait > 0 {
		e.Waited = waited
	}
	var id sql.NullInt64
	if err := l.conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", l.name).Scan(&id); err != nil || !id.Valid {
		return e
	}
	e.HolderID = id.Int64
	var user, host sql.NullString
	var secs sql.NullInt64
	if err := l.conn.QueryRowContext(ctx,
		"SELECT USER, HOST, TIME FROM information_schema.PROCESSLIST WHERE ID = ?", id.Int64,
	).Scan(&user, &host, &secs); err == nil {
		e.Holder = fmt.Sprintf("%s@%s, in its current state for %ds", user.String, host.String, secs.Int64)
	}
	return e
}

// Check reports whether this session still holds the lock: nil when it
// does, ErrLockLost (wrapped) when it does not, or when the question could
// not be asked or answered within lockCheckTimeout.
func (l *Lock) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, lockCheckTimeout)
	defer cancel()
	var owns sql.NullInt64
	if err := l.conn.QueryRowContext(cctx, "SELECT IS_USED_LOCK(?) = CONNECTION_ID()", l.name).Scan(&owns); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: lock %s could not be confirmed: %v", ErrLockLost, l.name, err)
	}
	if !owns.Valid || owns.Int64 != 1 {
		return fmt.Errorf("%w: lock %s is held by another session, or by none", ErrLockLost, l.name)
	}
	return nil
}

// Release frees the lock and closes its connection. The connection is not
// given back to the pool: its wait_timeout was raised for the lock alone.
func (l *Lock) Release() {
	ctx, cancel := context.WithTimeout(context.Background(), lockReleaseTimeout)
	defer cancel()
	if _, err := l.conn.ExecContext(ctx, "DO RELEASE_LOCK(?)", l.name); err != nil {
		slog.Warn("could not release the rotation lock; the index frees it when its connection closes",
			"db", l.dbName, "lock", l.name, "error", err)
	}
	l.discard()
}

// discard closes the connection without returning it to the pool.
func (l *Lock) discard() {
	_ = l.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = l.conn.Close()
}

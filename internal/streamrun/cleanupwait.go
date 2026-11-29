package streamrun

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// This file is the look BEFORE the resume-time cleanup (#1708). It never
// deletes, never kills and never changes what the cleanup removes: it reads the
// index server's process list, and either lets the cleanup start or waits.
//
// The outage it answers: a restart during the cleanup ends the client, but the
// driver only closes the socket, so the DELETE keeps running inside MySQL with
// its locks. The next start launched a second DELETE, which waited on those
// locks and failed at innodb_lock_wait_timeout (50 s) with an error that named
// a lock and not the cause. Every further restart added one more orphan.
//
// A batch INSERT does the same. A write that passes --write-timeout ends the
// run (indexer.ErrWriteDeadline) and the restart loop starts a new one, but the
// INSERT keeps executing inside MySQL with the row locks of every row it has
// written so far. The new run's cleanup DELETE then waited on those locks and
// failed at the lock timeout, and the main source of `watch` stopped on that
// error. So the look waits for an earlier run's batch INSERT too.
//
// Waiting also keeps the index CORRECT, not only alive. An orphan INSERT that
// waits on a gap lock does not block the cleanup DELETE (gap locks do not
// conflict with it), so without the wait the cleanup ran first, the replay
// re-inserted the same rows, and when the lock went away the orphan landed as
// well: every row of that batch indexed twice. And an orphan checkpoint write
// (the upsert into stream_state) that waits on a lock let the next start read
// the OLDER checkpoint, clean up past it, and die; when the orphan landed, the
// start after that resumed from the NEWER one, and the rows between the two
// were gone for good. So the look runs twice: before the saved checkpoint is
// read (every kind of statement below), and again right before the cleanup.

// DefaultResumeCleanupWait is how long a start waits for an earlier cleanup
// before giving up. The longest cleanup measured is about 30 minutes (#1690,
// a 48 GB index with no floor), so an hour covers one that began just before
// the restart with the same again to spare.
const DefaultResumeCleanupWait = time.Hour

// ResumeCleanupWait is the effective ceiling, set from --cleanup-wait-timeout
// at startup. A var for the same reason indexer.WriteTimeout is one: a flag
// sets it and tests shorten it. Zero turns the look off and the cleanup starts
// at once, as it did before #1708; negative is rejected by One.
var ResumeCleanupWait = DefaultResumeCleanupWait

// resumeCleanupPoll is how often the wait looks again.
var resumeCleanupPoll = 5 * time.Second

// cleanupProbeTimeout bounds one read of the process list.
const cleanupProbeTimeout = 10 * time.Second

// cleanupProbeMaxFailures is how many reads in a row may fail DURING a wait
// before the wait ends and the cleanup starts as it would have without the
// look. The first read failing ends it at once (see waitForEarlierCleanup).
const cleanupProbeMaxFailures = 3

// PhaseResumeCleanupWaiting is the OnPhase value while a start waits for a
// cleanup that an earlier run left executing on the index server. No cleanup
// of this run has started yet.
const PhaseResumeCleanupWaiting = "resume_cleanup_waiting"

// ErrEarlierCleanupRunning tags the failure of a start that waited the whole
// ceiling for an earlier cleanup. Callers match it with errors.Is; the text is
// for people and may change.
var ErrEarlierCleanupRunning = errors.New("an earlier resume cleanup is still running on the index")

// EarlierCleanupError is the ceiling failure with what was seen.
type EarlierCleanupError struct {
	// ConnectionID is the index server's id for the oldest cleanup still
	// running, the value KILL takes.
	ConnectionID uint64
	// Running is how long that statement had been executing at the last look.
	Running time.Duration
	// Waited is how long this start waited before giving up.
	Waited time.Duration
	// Count is how many such statements were running at the last look.
	Count int
	// Statement names what the oldest of them is (earlierStatementKind):
	// a cleanup, an index write or a checkpoint write.
	Statement string
}

func (e *EarlierCleanupError) Error() string {
	others := ""
	if e.Count > 1 {
		others = fmt.Sprintf(" (and %d more)", e.Count-1)
	}
	what := ErrEarlierCleanupRunning.Error()
	if e.Statement != "" && e.Statement != kindCleanup {
		what = article(e.Statement) + " from an earlier run is still running on the index"
	}
	return fmt.Sprintf("%s: connection id %d%s, running for %s; waited %s and capture did not start. "+
		"Let it finish, or end it on the index server with KILL %d, then start capture again. "+
		"Raise --cleanup-wait-timeout to wait longer",
		what, e.ConnectionID, others,
		e.Running.Round(time.Second), e.Waited.Round(time.Second), e.ConnectionID)
}

func (e *EarlierCleanupError) Unwrap() error { return ErrEarlierCleanupRunning }

// processRow is one row of information_schema.PROCESSLIST.
type processRow struct {
	ID      uint64
	User    sql.NullString
	DB      sql.NullString
	Seconds int64
	Info    sql.NullString
	// Self marks the connection that ran the read.
	Self bool
}

// The statements the cleanup runs, as the process list shows them once
// whitespace is collapsed and case is folded. The position delete has two
// spellings (with and without the floor term); the GTID straggler delete has
// one. TestCleanupRecognizerMatchesTheRealStatements feeds the statements the
// cleanup actually sends through isResumeCleanupStatement, so an edit to them
// that this list does not follow turns that test red.
const (
	cleanupStmtPrefix   = "DELETE FROM BINLOG_EVENTS WHERE "
	cleanupStmtPosition = "(CHAR_LENGTH(BINLOG_FILE) > CHAR_LENGTH("
	cleanupStmtFloor    = "EVENT_ID >= "
	cleanupStmtFloorAnd = " AND ("
	cleanupStmtGTID     = "GTID IN ("
)

// isResumeCleanupStatement reports whether a process list statement is the
// resume-time cleanup. Strict on purpose: a match makes a start WAIT, so
// taking another statement for the cleanup would leave capture waiting on
// something that is not ours. A statement cut short before the part that
// tells it apart does not match, and the cleanup then starts as before.
func isResumeCleanupStatement(info string) bool {
	s := strings.ToUpper(strings.Join(strings.Fields(info), " "))
	rest, ok := strings.CutPrefix(s, cleanupStmtPrefix)
	if !ok {
		return false
	}
	if strings.HasPrefix(rest, cleanupStmtGTID) || strings.HasPrefix(rest, cleanupStmtPosition) {
		return true
	}
	// With a floor: "EVENT_ID >= <one token> AND (" and then the position
	// predicate. The token is "?" for a prepared statement and digits when the
	// driver interpolates.
	rest, ok = strings.CutPrefix(rest, cleanupStmtFloor)
	if !ok {
		return false
	}
	token, rest, ok := strings.Cut(rest, cleanupStmtFloorAnd)
	if !ok || token == "" || strings.ContainsAny(token, " ()") {
		return false
	}
	return strings.HasPrefix(rest, cleanupStmtPosition)
}

// isOrphanBatchInsert reports whether a process list statement is a batch
// INSERT of this capture: the exact statement indexer.InsertBatch sends, with
// its whole column list. Strict for the same reason as the cleanup's
// recognizer: a match makes a start WAIT. Another INSERT into binlog_events
// (another column list, INSERT IGNORE, INSERT ... SELECT, REPLACE, a
// schema-qualified table) does not match, and neither does a statement cut
// short before VALUES.
func isOrphanBatchInsert(info string) bool {
	s := strings.ToUpper(strings.Join(strings.Fields(info), " "))
	rest, ok := strings.CutPrefix(s, orphanInsertPrefix)
	if !ok {
		return false
	}
	return strings.HasPrefix(strings.TrimPrefix(rest, " "), "(")
}

// orphanInsertPrefix is indexer.BatchInsertPrefix as the process list shows it
// once whitespace is collapsed and case is folded.
var orphanInsertPrefix = strings.ToUpper(strings.Join(strings.Fields(indexer.BatchInsertPrefix()), " "))

// checkpointStmtPrefix is how both checkpoint writers of this package
// (saveCheckpoint and persistGapAutoAdvance) begin, once whitespace is
// collapsed and case is folded: the upsert into stream_state with its first
// twelve columns. TestCheckpointRecognizerMatchesTheRealStatements feeds the
// real statements through isOrphanCheckpointWrite.
const checkpointStmtPrefix = "INSERT INTO STREAM_STATE (ID, MODE, BINLOG_FILE, BINLOG_POSITION, GTID_SET, FLAVOR, " +
	"EVENTS_INDEXED, LAST_EVENT_TIME, LAST_CHECKPOINT, SERVER_ID, BINTRAIL_ID, SOURCE_IDENTITY, "

// isOrphanCheckpointWrite reports whether a process list statement is a
// checkpoint write of this capture. Strict as the others: another statement on
// stream_state (an acknowledgement UPDATE, another column list) does not
// match, and neither does one cut short inside the column list.
func isOrphanCheckpointWrite(info string) bool {
	s := strings.ToUpper(strings.Join(strings.Fields(info), " "))
	return strings.HasPrefix(s, checkpointStmtPrefix)
}

// The kinds of statement the look waits for.
const (
	kindCleanup    = "cleanup"
	kindIndexWrite = "index write"
	kindCheckpoint = "checkpoint write"
)

// earlierStatementKind names a process list statement the look waits for, or
// returns "" for one it does not.
func earlierStatementKind(info string) string {
	switch {
	case isResumeCleanupStatement(info):
		return kindCleanup
	case isOrphanBatchInsert(info):
		return kindIndexWrite
	case isOrphanCheckpointWrite(info):
		return kindCheckpoint
	}
	return ""
}

// article puts "a" or "an" before a kind.
func article(kind string) string {
	if kind == kindIndexWrite {
		return "an " + kind
	}
	return "a " + kind
}

// earlierCleanups picks, from one read of the process list, the cleanups (and
// the batch INSERTs and checkpoint writes, earlierStatementKind) other
// connections are running as the same user on the same database as the
// connection that did the read. Oldest first.
//
// User and database are compared exactly, and both sides come from the process
// list itself, so nothing depends on how a DSN spells them. The database is
// load-bearing: a daemon keeps one index database per source under ONE user,
// and another source's cleanup does not lock this one's table.
func earlierCleanups(rows []processRow) ([]processRow, error) {
	var self *processRow
	for i := range rows {
		if rows[i].Self {
			self = &rows[i]
			break
		}
	}
	switch {
	case self == nil:
		return nil, errors.New("the process list does not show this connection")
	case !self.User.Valid || self.User.String == "":
		return nil, errors.New("the process list shows no user for this connection")
	case !self.DB.Valid || self.DB.String == "":
		return nil, errors.New("the process list shows no database for this connection")
	}
	var found []processRow
	for _, r := range rows {
		if r.Self || !r.User.Valid || r.User.String != self.User.String {
			continue
		}
		if !r.DB.Valid || r.DB.String != self.DB.String {
			continue
		}
		if !r.Info.Valid || earlierStatementKind(r.Info.String) == "" {
			continue
		}
		found = append(found, r)
	}
	// Oldest first, and by id among equals so the one reported is stable.
	slices.SortFunc(found, func(a, b processRow) int {
		if c := cmp.Compare(b.Seconds, a.Seconds); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return found, nil
}

// cleanupProbe reads the process list once.
type cleanupProbe func(ctx context.Context) ([]processRow, error)

// processListProbe reads information_schema.PROCESSLIST on the index server.
//
// That table and not performance_schema.threads: it exists on MySQL 8.0, 8.4
// and MariaDB, and it needs no grant. Without the PROCESS privilege a user
// sees the threads of its own account, which is every connection this look is
// for. performance_schema needs a SELECT grant the index user is not asked to
// have.
func processListProbe(db *sql.DB) cleanupProbe {
	return func(ctx context.Context) ([]processRow, error) {
		ctx, cancel := context.WithTimeout(ctx, cleanupProbeTimeout)
		defer cancel()
		rows, err := db.QueryContext(ctx,
			`SELECT ID, USER, DB, TIME, INFO, ID = CONNECTION_ID() FROM information_schema.PROCESSLIST`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []processRow
		for rows.Next() {
			var r processRow
			var seconds sql.NullInt64
			if err := rows.Scan(&r.ID, &r.User, &r.DB, &seconds, &r.Info, &r.Self); err != nil {
				return nil, err
			}
			r.Seconds = seconds.Int64
			out = append(out, r)
		}
		return out, rows.Err()
	}
}

// cleanupWaitDetail is the short qualifier a supervisor shows beside the
// waiting phase.
func cleanupWaitDetail(found []processRow) string { return waitDetail(found, true) }

// waitDetail is cleanupWaitDetail, with or without the kind of statement (the
// printed line names it already).
func waitDetail(found []processRow, withKind bool) string {
	d := fmt.Sprintf("connection %d, running for %s", found[0].ID, (time.Duration(found[0].Seconds) * time.Second).String())
	if k := rowKind(found[0]); withKind && k != kindCleanup {
		d += ", " + article(k)
	}
	if len(found) > 1 {
		d += fmt.Sprintf(", and %d more", len(found)-1)
	}
	return d
}

// waitAllowance says how long this look may wait. A look whose start already
// spent its --cleanup-wait-timeout gets the smallest ceiling, which reads as
// "1ns" and means no wait at all.
func waitAllowance(ceiling time.Duration) string {
	if ceiling < time.Millisecond {
		return "no wait left in this start's --cleanup-wait-timeout"
	}
	return "waiting for it, up to " + ceiling.Round(time.Millisecond).String()
}

// rowKind is earlierStatementKind of a row the look found.
func rowKind(r processRow) string {
	return earlierStatementKind(r.Info.String)
}

// waitNoun names what the start waits for, for the lines it prints.
func waitNoun(r processRow) string { return article(rowKind(r)) }

// waitForEarlierCleanup returns nil when the resume-time cleanup may start:
// no earlier one is running, or the look could not be done. It returns an
// *EarlierCleanupError when one is still running after ceiling, and ctx's
// error when the stream is stopped while it waits.
//
// A look that fails is not a capture failure. Before #1708 there was no look
// at all, so a server that refuses it, or has no such table, starts exactly as
// it did. The same holds for cleanupProbeMaxFailures failed looks in a row
// during a wait. One failed look in the middle keeps waiting: a cleanup was
// running a moment ago, and starting a second one on a hiccup is the collision
// this exists to prevent.
func waitForEarlierCleanup(ctx context.Context, probe cleanupProbe, hooks *Hooks, ceiling, poll time.Duration) error {
	if ceiling <= 0 {
		return nil
	}
	started := time.Now()
	var last []processRow
	failures := 0
	announce := func(phase, detail string) {
		if hooks == nil {
			return
		}
		if hooks.OnPhase != nil {
			hooks.OnPhase(phase)
		}
		if hooks.OnPhaseDetail != nil {
			hooks.OnPhaseDetail(detail)
		}
	}
	for {
		rows, err := probe(ctx)
		if err != nil && ctx.Err() != nil {
			if last != nil {
				announce("", "")
			}
			return fmt.Errorf("stopped while waiting for an earlier resume cleanup: %w", ctx.Err())
		}
		var found []processRow
		if err == nil {
			found, err = earlierCleanups(rows)
		}
		switch {
		case err != nil:
			failures++
			if last == nil || failures >= cleanupProbeMaxFailures {
				slog.Warn("could not look for earlier writes to the index (an earlier run's cleanup, batch INSERT or checkpoint write); starting without the look",
					"error", err, "failed_looks", failures)
				if last != nil {
					announce("", "")
				}
				return nil
			}
			slog.Warn("could not look again for the earlier write to the index; still waiting", "error", err, "failed_looks", failures)
		case len(found) == 0:
			if last != nil {
				announce("", "")
				waited := time.Since(started).Round(time.Second)
				noun := rowKind(last[0])
				fmt.Printf("Cleanup: the earlier %s finished after a %s wait ✓\n", noun, waited)
				slog.Info("the earlier statement finished; starting this run's cleanup", "statement", noun, "waited", waited)
			}
			return nil
		default:
			failures = 0
			if last == nil {
				fmt.Printf("Cleanup: %s from a previous run is still running on the index (%s); %s\n",
					waitNoun(found[0]), waitDetail(found, false), waitAllowance(ceiling))
				slog.Warn("a statement from a previous run is still running on the index; waiting for it before this run's cleanup",
					"statement", waitNoun(found[0]), "connection_id", found[0].ID, "running_seconds", found[0].Seconds,
					"count", len(found), "wait_left", ceiling.Round(time.Millisecond))
			}
			last = found
			announce(PhaseResumeCleanupWaiting, cleanupWaitDetail(found))
		}
		waited := time.Since(started)
		if waited >= ceiling {
			announce("", "")
			return &EarlierCleanupError{
				ConnectionID: last[0].ID,
				Running:      time.Duration(last[0].Seconds) * time.Second,
				Waited:       waited,
				Count:        len(last),
				Statement:    rowKind(last[0]),
			}
		}
		// Never sleep past the ceiling: the last look lands on it.
		select {
		case <-time.After(min(poll, ceiling-waited)):
		case <-ctx.Done():
			announce("", "")
			return fmt.Errorf("stopped while waiting for an earlier resume cleanup: %w", ctx.Err())
		}
	}
}

// lookBudget is the wait one pass of One may spend in its looks: the look
// before the saved checkpoint is read and the one before the cleanup share
// --cleanup-wait-timeout, so a start never waits twice the ceiling. Not safe
// for concurrent use; one pass looks from one goroutine.
type lookBudget struct {
	ceiling time.Duration
	spent   time.Duration
	probe   func(*sql.DB) cleanupProbe
	poll    time.Duration
}

func newLookBudget() *lookBudget {
	return &lookBudget{ceiling: ResumeCleanupWait, probe: lookProbe, poll: resumeCleanupPoll}
}

// lookProbe is how a pass reads the process list; a seam so a test of One can
// script what the looks see.
var lookProbe = processListProbe

// await is waitForEarlierCleanup as One calls it. stopped means the stream was
// stopped while it waited, and One returns without an error: the operator
// asked for the stop, nothing of this run had started, and there is no
// position to flush. A ceiling of zero turns the look off. Once the budget is
// spent a later look still reads the process list once, and fails at once if
// an earlier statement is still there.
func (b *lookBudget) await(ctx context.Context, db *sql.DB, hooks *Hooks) (stopped bool, err error) {
	if b.ceiling <= 0 {
		return false, nil
	}
	start := time.Now()
	remaining := max(b.ceiling-b.spent, time.Nanosecond)
	err = waitForEarlierCleanup(ctx, b.probe(db), hooks, remaining, b.poll)
	b.spent += time.Since(start)
	var ec *EarlierCleanupError
	if errors.As(err, &ec) {
		ec.Waited = b.spent // the whole wait of this start, not only this look's share
	}
	if err != nil && ctx.Err() != nil && !errors.Is(err, ErrEarlierCleanupRunning) {
		slog.Info("stopped while waiting for an earlier resume cleanup; capture had not started")
		return true, nil
	}
	return false, err
}

// ErrResumeCleanupLockWait tags a resume cleanup that failed because MySQL ran
// out of innodb_lock_wait_timeout waiting for row locks another connection
// holds on binlog_events, or picked the cleanup as the victim of a deadlock
// with such a connection. The look above waits for the statements it can see;
// this is what is left when the lock holder is one it cannot (a transaction
// that is no longer executing a statement, so the process list shows no text,
// or a batch INSERT that started between the look and the DELETE). Nothing of
// the run was written yet, so starting again is safe: the next start looks
// and cleans up again. Callers match it with errors.Is; the text may change.
var ErrResumeCleanupLockWait = errors.New("the resume cleanup could not get row locks another index connection holds")

// ER_LOCK_WAIT_TIMEOUT and ER_LOCK_DEADLOCK.
const (
	mysqlErrLockWaitTimeout = 1205
	mysqlErrLockDeadlock    = 1213
)

// resumeCleanupFailure is the error One returns when the resume cleanup fails.
// A lock wait timeout or a deadlock carries ErrResumeCleanupLockWait as well
// as the server's own error, so the number still reaches whoever reads it.
func resumeCleanupFailure(err error) error {
	var my *drivermysql.MySQLError
	if errors.As(err, &my) && (my.Number == mysqlErrLockWaitTimeout || my.Number == mysqlErrLockDeadlock) {
		return fmt.Errorf("failed to dedup events since checkpoint: %w: %w", ErrResumeCleanupLockWait, err)
	}
	return fmt.Errorf("failed to dedup events since checkpoint: %w", err)
}

package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
)

// Edge cases written down before the recognizer of an orphan batch INSERT.
// A write that passed --write-timeout keeps executing inside MySQL with its row
// locks; the next start's cleanup DELETE waits on them. Each is a row below.
//
//	statement text : ours (real batch, one row and several), lower case, extra
//	                 spaces, tabs and newlines, no space before the first row,
//	                 literals instead of "?", cut short after VALUES (, cut
//	                 short at VALUES, inside the column list, before the
//	                 column list, empty, only spaces, NULL
//	not ours       : an INSERT into another table, into a table that starts
//	                 like ours, schema qualified, INSERT IGNORE, REPLACE,
//	                 INSERT ... SELECT, another column list, a column list that
//	                 is ours plus one more, a SELECT, the cleanup DELETEs, our
//	                 statement inside a comment or a string
//	who runs it    : another user, another database, a database that differs
//	                 only in case, no database, this same connection
//	together       : an orphan INSERT and an earlier cleanup at once

// realBatchInsert is the statement indexer.InsertBatch sends for n rows,
// captured from the real function.
func realBatchInsert(t *testing.T, n int) string {
	t.Helper()
	m := &capturingMatcher{}
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(m))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectExec("").WillReturnResult(sqlmock.NewResult(1, int64(n)))
	batch := make([]event.Event, n)
	for i := range batch {
		batch[i] = event.Event{
			BinlogFile: "binlog.000042", StartPos: 5000, EndPos: 5100,
			Timestamp: time.Date(2026, 2, 19, 14, 0, 0, 0, time.UTC),
			Schema:    "shop", Table: "orders", EventType: event.EventInsert,
			PKValues: "1", RowAfter: map[string]any{"id": 1},
		}
	}
	if _, err := indexer.New(db, 1000).InsertBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if len(m.seen) != 1 {
		t.Fatalf("InsertBatch sent %d statements, want 1: %q", len(m.seen), m.seen)
	}
	return m.seen[0]
}

// TestOrphanInsertRecognizerMatchesTheRealStatement is the seam: the
// recognizer reads indexer.BatchInsertPrefix, and this feeds it what the real
// InsertBatch sends, so an edit to the statement that the recognizer does not
// follow turns this red. The cleanup's own recognizer must not take it.
func TestOrphanInsertRecognizerMatchesTheRealStatement(t *testing.T) {
	for _, n := range []int{1, 3} {
		stmt := realBatchInsert(t, n)
		if !isOrphanBatchInsert(stmt) {
			t.Errorf("%d rows: the real batch INSERT is not recognized:\n%s", n, stmt)
		}
		if isResumeCleanupStatement(stmt) {
			t.Errorf("%d rows: the cleanup recognizer takes the batch INSERT for a cleanup", n)
		}
	}
}

func TestIsOrphanBatchInsert(t *testing.T) {
	ours := realBatchInsert(t, 2)
	cols := strings.TrimSuffix(strings.TrimPrefix(indexer.BatchInsertPrefix(), "INSERT INTO binlog_events ("), ") VALUES")
	values := ours[len(indexer.BatchInsertPrefix()):]
	for _, c := range []struct {
		name, info string
		want       bool
	}{
		{"the real statement", ours, true},
		{"lower case", strings.ToLower(ours), true},
		{"upper case", strings.ToUpper(ours), true},
		{"spaces inside the column list (never how ours is sent)", "  \n\tINSERT   INTO\n binlog_events\t(" + strings.ReplaceAll(cols, ", ", " ,\n  ") + " )  VALUES\n  (?, ?)", false},
		{"collapsed whitespace", "INSERT  INTO  binlog_events  (" + strings.ReplaceAll(cols, ", ", ",\n\t") + ")\n VALUES\t" + values, true},
		{"no space before the first row", "INSERT INTO binlog_events (" + cols + ") VALUES(?, ?)", true},
		{"literals instead of placeholders", "INSERT INTO binlog_events (" + cols + ") VALUES ('binlog.000042', 5000, 5100", true},
		{"cut short after VALUES (", "INSERT INTO binlog_events (" + cols + ") VALUES (", true},
		{"cut short at VALUES", "INSERT INTO binlog_events (" + cols + ") VALUES", false},
		{"cut short inside VALUES", "INSERT INTO binlog_events (" + cols + ") VAL", false},
		{"cut short inside the column list", "INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_ti", false},
		{"cut short before the column list", "INSERT INTO binlog_events", false},
		{"empty", "", false},
		{"only spaces", " \n\t ", false},
		{"another table", "INSERT INTO schema_changes (" + cols + ") VALUES (?)", false},
		{"a table that starts like ours", "INSERT INTO binlog_events_old (" + cols + ") VALUES (?)", false},
		{"schema qualified", "INSERT INTO idx.binlog_events (" + cols + ") VALUES (?)", false},
		{"insert ignore", "INSERT IGNORE INTO binlog_events (" + cols + ") VALUES (?)", false},
		{"replace", "REPLACE INTO binlog_events (" + cols + ") VALUES (?)", false},
		{"insert select", "INSERT INTO binlog_events (" + cols + ") SELECT * FROM binlog_events_old", false},
		{"another column list", "INSERT INTO binlog_events (binlog_file, start_pos, end_pos) VALUES (?, ?, ?)", false},
		{"our column list plus one more", "INSERT INTO binlog_events (" + cols + ", extra) VALUES (?)", false},
		{"a select", "SELECT binlog_file FROM binlog_events WHERE start_pos >= ?", false},
		{"the position cleanup", stmtPosition, false},
		{"the floor cleanup", stmtFloor, false},
		{"the gtid cleanup", stmtGTID, false},
		{"inside a comment", "/* " + ours + " */ SELECT 1", false},
		{"inside a string", "SELECT '" + ours + "'", false},
	} {
		if got := isOrphanBatchInsert(c.info); got != c.want {
			t.Errorf("%s: isOrphanBatchInsert = %v, want %v\n%q", c.name, got, c.want, c.info)
		}
	}
}

func TestEarlierCleanups_orphanInsert(t *testing.T) {
	insert := nstr(realBatchInsert(t, 2))
	self := processRow{ID: 10, User: nstr("bintrail"), DB: nstr("bintrail_idx_a"), Info: nstr("SELECT ID FROM information_schema.PROCESSLIST"), Self: true}
	row := func(id uint64, user, db string, secs int64, info sql.NullString) processRow {
		r := processRow{ID: id, User: nstr(user), Seconds: secs, Info: info}
		if db != "" {
			r.DB = nstr(db)
		}
		return r
	}
	for _, c := range []struct {
		name string
		rows []processRow
		want []uint64
	}{
		{"an orphan batch INSERT", []processRow{self, row(7, "bintrail", "bintrail_idx_a", 60, insert)}, []uint64{7}},
		{"another user", []processRow{self, row(7, "reporting", "bintrail_idx_a", 60, insert)}, nil},
		{"another database (another source of this daemon)", []processRow{self, row(7, "bintrail", "bintrail_idx_b", 60, insert)}, nil},
		{"database differs only in case", []processRow{self, row(7, "bintrail", "BINTRAIL_IDX_A", 60, insert)}, nil},
		{"no database", []processRow{self, row(7, "bintrail", "", 60, insert)}, nil},
		{"this connection itself", []processRow{{ID: 10, User: nstr("bintrail"), DB: nstr("bintrail_idx_a"), Info: insert, Self: true}}, nil},
		{"an INSERT of another shape", []processRow{self, row(7, "bintrail", "bintrail_idx_a", 60, nstr("INSERT INTO binlog_events (gtid) VALUES (?)"))}, nil},
		{"cut short before VALUES", []processRow{self, row(7, "bintrail", "bintrail_idx_a", 60, nstr("INSERT INTO binlog_events (binlog_file, start_pos"))}, nil},
		{"an orphan INSERT and an earlier cleanup, oldest first", []processRow{
			row(9, "bintrail", "bintrail_idx_a", 60, insert), self,
			row(7, "bintrail", "bintrail_idx_a", 812, nstr(stmtFloor))}, []uint64{7, 9}},
	} {
		found, err := earlierCleanups(c.rows)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		var got []uint64
		for _, r := range found {
			got = append(got, r.ID)
		}
		if !slicesEqual(got, c.want) {
			t.Errorf("%s: found %v, want %v", c.name, got, c.want)
		}
	}
}

func slicesEqual(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The start waits for an orphan INSERT exactly as for a cleanup, says what it
// waits on, and starts when it is gone.
func TestWaitForEarlierCleanup_waitsForAnOrphanInsert(t *testing.T) {
	self := processRow{ID: 10, User: nstr("bintrail"), DB: nstr("idx"), Self: true}
	orphan := processRow{ID: 7, User: nstr("bintrail"), DB: nstr("idx"), Seconds: 75, Info: nstr(realBatchInsert(t, 2))}
	busy := func() ([]processRow, error) { return []processRow{self, orphan}, nil }
	idle := func() ([]processRow, error) { return []processRow{self}, nil }
	p := &scriptedProbe{answers: []func() ([]processRow, error){busy, busy, idle}}
	var log phaseLog
	if err := waitForEarlierCleanup(context.Background(), p.probe, log.hooks(), time.Hour, 5*time.Millisecond); err != nil {
		t.Fatalf("the INSERT went away and the wait still failed: %v", err)
	}
	if p.count() != 3 {
		t.Errorf("%d looks, want 3 (two busy, one idle)", p.count())
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.phases) != 3 || log.phases[0] != PhaseResumeCleanupWaiting || log.phases[2] != "" {
		t.Errorf("phases = %q, want waiting twice and then cleared", log.phases)
	}
	if log.details[0] != "connection 7, running for 1m15s, an index write" {
		t.Errorf("details = %q", log.details)
	}

	// The ceiling failure names an index write, and is still the same error.
	p = &scriptedProbe{answers: []func() ([]processRow, error){busy}}
	err := waitForEarlierCleanup(context.Background(), p.probe, nil, 20*time.Millisecond, 5*time.Millisecond)
	var ec *EarlierCleanupError
	if !errors.As(err, &ec) || ec.Statement != kindIndexWrite || !errors.Is(err, ErrEarlierCleanupRunning) {
		t.Fatalf("ceiling: %v", err)
	}
	if !strings.HasPrefix(err.Error(), "an index write from an earlier run is still running on the index: connection id 7") {
		t.Errorf("ceiling text: %s", err)
	}
	t.Logf("ceiling text: %s", err)
}

// TestResumeCleanupFailure: a lock wait timeout of the cleanup carries the
// sentinel the main source's restart loop keys on AND the server's error;
// nothing else does.
func TestResumeCleanupFailure(t *testing.T) {
	lockWait := &drivermysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"lock wait timeout", lockWait, true},
		{"lock wait timeout, wrapped", errors.Join(errors.New("delete events since checkpoint binlog.000042:5000"), lockWait), true},
		{"deadlock", &drivermysql.MySQLError{Number: 1213, Message: "Deadlock found"}, true},
		{"too many connections", &drivermysql.MySQLError{Number: 1040, Message: "Too many connections"}, false},
		{"a text that only reads like it", errors.New("Error 1205 (HY000): Lock wait timeout exceeded"), false},
		{"connection gone", errors.New("invalid connection"), false},
	} {
		got := resumeCleanupFailure(c.err)
		if errors.Is(got, ErrResumeCleanupLockWait) != c.want {
			t.Errorf("%s: tagged = %v, want %v (%v)", c.name, !c.want, c.want, got)
		}
		if !errors.Is(got, c.err) {
			t.Errorf("%s: the cause is lost: %v", c.name, got)
		}
		if !strings.HasPrefix(got.Error(), "failed to dedup events since checkpoint: ") {
			t.Errorf("%s: text = %q", c.name, got)
		}
		var my, in *drivermysql.MySQLError
		if c.want && (!errors.As(got, &my) || !errors.As(c.err, &in) || my.Number != in.Number) {
			t.Errorf("%s: the server's error number does not reach the caller: %v", c.name, got)
		}
	}
	t.Logf("as an operator reads it: %v", resumeCleanupFailure(lockWait))
}

// TestOneClassifiesEveryCleanupFailure guards the wiring in One: both places
// that run the resume cleanup return its failure through ownedCleanupFailure,
// which hands every failure but a capture taken over (#3393) to
// resumeCleanupFailure.
func TestOneClassifiesEveryCleanupFailure(t *testing.T) {
	raw, err := os.ReadFile("streamrun.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	if n := strings.Count(src, "return ownedCleanupFailure(err)"); n != 2 {
		t.Errorf("found %d cleanups that classify their failure, want 2 (position and GTID)", n)
	}
	// Both run inside the owner's transaction (#3393): a cleanup outside it
	// would remove what a run that took over had indexed.
	if n := strings.Count(src, "cleanupOwned(indexDB, owner, func(ex indexExecer)"); n != 2 {
		t.Errorf("found %d resume cleanups fenced by the capture owner, want 2 (position and GTID)", n)
	}
	for _, unfenced := range []string{"deleteEventsSinceCheckpoint(indexDB", "deleteEventsSinceCheckpointGTID(indexDB"} {
		if strings.Contains(src, unfenced) {
			t.Errorf("streamrun.go runs %s...) outside the capture owner's transaction", unfenced)
		}
	}
	owned, err := os.ReadFile("capture_owner.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(owned), "return resumeCleanupFailure(err)") {
		t.Error("ownedCleanupFailure no longer hands a cleanup failure to resumeCleanupFailure")
	}
	if strings.Contains(src, `"failed to dedup events since checkpoint: %w"`) {
		t.Error("streamrun.go returns a cleanup failure without resumeCleanupFailure; a lock wait timeout there would end the main source again")
	}
}

// realCheckpointWrites are the statements saveCheckpoint and
// persistGapAutoAdvance send, captured from the real functions.
func realCheckpointWrites(t *testing.T) []string {
	t.Helper()
	m := &capturingMatcher{}
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(m))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for range 3 {
		mock.ExpectExec("").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	st := &streamState{mode: "position", binlogFile: "binlog.000042", binlogPos: 5000, flavor: "mysql", serverID: 1}
	if err := saveCheckpoint(db, st); err != nil {
		t.Fatal(err)
	}
	if err := persistGapAutoAdvance(db, st, "gap"); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if len(m.seen) != 3 {
		t.Fatalf("captured %d statements, want 3", len(m.seen))
	}
	return m.seen
}

// TestCheckpointRecognizerMatchesTheRealStatements is the seam for the
// checkpoint writes: an edit to their column list that the recognizer does not
// follow turns this red.
func TestCheckpointRecognizerMatchesTheRealStatements(t *testing.T) {
	for i, stmt := range realCheckpointWrites(t) {
		if got := earlierStatementKind(stmt); got != kindCheckpoint {
			t.Errorf("statement %d: kind %q, want %q:\n%s", i, got, kindCheckpoint, stmt)
		}
	}
}

func TestIsOrphanCheckpointWrite(t *testing.T) {
	ours := realCheckpointWrites(t)[0]
	for _, c := range []struct {
		name, info string
		want       bool
	}{
		{"the real statement", ours, true},
		{"lower case", strings.ToLower(ours), true},
		{"collapsed differently", strings.ReplaceAll(ours, "\n", "\n\n\t  "), true},
		{"cut short after the thirteenth column", "INSERT INTO stream_state (id, mode, binlog_file, binlog_position, gtid_set, flavor, events_indexed, last_event_time, last_checkpoint, server_id, bintrail_id, source_identity, capture_skips", true},
		{"cut short inside the column list", "INSERT INTO stream_state (id, mode, binlog_file, binlog_position, gtid_set", false},
		{"empty", "", false},
		{"the acknowledgement update", "UPDATE stream_state SET capture_skips_ack = ? WHERE id = 1", false},
		{"the gap acknowledgement", "UPDATE stream_state SET gap_acked_at = UTC_TIMESTAMP() WHERE id = 1 AND gap_lost_at IS NOT NULL", false},
		{"the PostgreSQL capture's write", "INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, capture_skips) VALUES (1, ?, ?, ?, UTC_TIMESTAMP(), ?)", false},
		{"a read", "SELECT mode, binlog_file, binlog_position FROM stream_state WHERE id = 1", false},
		{"a read that locks", "SELECT id FROM stream_state WHERE id = 1 FOR UPDATE", false},
		{"another table", strings.Replace(ours, "stream_state", "stream_state_old", 1), false},
		{"schema qualified", strings.Replace(ours, "stream_state", "idx.stream_state", 1), false},
		{"replace", strings.Replace(ours, "INSERT INTO", "REPLACE INTO", 1), false},
		{"inside a comment", "/* " + ours + " */ SELECT 1", false},
		{"the batch insert", realBatchInsert(t, 1), false},
		{"a cleanup", stmtFloor, false},
	} {
		if got := isOrphanCheckpointWrite(c.info); got != c.want {
			t.Errorf("%s: isOrphanCheckpointWrite = %v, want %v\n%q", c.name, got, c.want, c.info)
		}
	}
}

// The detail and the ceiling text name a checkpoint write.
func TestWaitForEarlierCleanup_checkpointWriteWording(t *testing.T) {
	self := processRow{ID: 10, User: nstr("bintrail"), DB: nstr("idx"), Self: true}
	orphan := processRow{ID: 7, User: nstr("bintrail"), DB: nstr("idx"), Seconds: 3, Info: nstr(realCheckpointWrites(t)[0])}
	if d := cleanupWaitDetail([]processRow{orphan}); d != "connection 7, running for 3s, a checkpoint write" {
		t.Errorf("detail = %q", d)
	}
	p := &scriptedProbe{answers: []func() ([]processRow, error){func() ([]processRow, error) { return []processRow{self, orphan}, nil }}}
	err := waitForEarlierCleanup(context.Background(), p.probe, nil, 20*time.Millisecond, 5*time.Millisecond)
	if err == nil || !strings.HasPrefix(err.Error(), "a checkpoint write from an earlier run is still running on the index: connection id 7") {
		t.Errorf("ceiling text: %v", err)
	}
	if d := cleanupWaitDetail([]processRow{{ID: 7, Seconds: 3, Info: nstr(stmtFloor)}}); d != "connection 7, running for 3s" {
		t.Errorf("a cleanup's detail changed: %q", d)
	}
}

// TestOneLooksBeforeReadingTheCheckpoint guards the wiring: the look runs
// right before the capture is claimed and the saved checkpoint is read
// (claimAndLoad, #3393), with only the lost-lock check between them.
func TestOneLooksBeforeReadingTheCheckpoint(t *testing.T) {
	raw, err := os.ReadFile("streamrun.go")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(raw), "\n")
	want := []string{
		"if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {",
		"return err",
		"}",
		"if stopWithoutFlush(ctx) {",
		"return ErrStopWithoutFlush",
		"}",
	}
	found := 0
	for i, l := range lines {
		if !strings.Contains(l, "owner, saved, err := claimAndLoad(ctx, indexDB)") {
			continue
		}
		found++
		// The code lines before it, comments and blank lines skipped.
		var before []string
		for j := i - 1; j >= 0 && len(before) < len(want); j-- {
			if c := strings.TrimSpace(lines[j]); c != "" && !strings.HasPrefix(c, "//") {
				before = append([]string{c}, before...)
			}
		}
		if strings.Join(before, "\n") != strings.Join(want, "\n") {
			t.Errorf("streamrun.go:%d reads the saved checkpoint without looking for an earlier run's writes first:\n%s",
				i+1, strings.Join(before, "\n"))
		}
	}
	if found != 1 {
		t.Errorf("found %d reads of the saved checkpoint in One, want 1", found)
	}
}

// TestWaitLines prints the lines an operator reads, from real statements, and
// pins that the printed line names the statement once.
func TestWaitLines(t *testing.T) {
	for _, info := range []string{stmtFloor, realBatchInsert(t, 2), realCheckpointWrites(t)[0]} {
		found := []processRow{{ID: 812, Seconds: 40, Info: nstr(info)}}
		line := fmt.Sprintf("Cleanup: %s from a previous run is still running on the index (%s); %s",
			waitNoun(found[0]), waitDetail(found, false), waitAllowance(time.Hour))
		if strings.Count(line, rowKind(found[0])) != 1 {
			t.Errorf("the line names the statement more than once: %s", line)
		}
		t.Logf("line:   %s", line)
		t.Logf("detail: %s", cleanupWaitDetail(found))
	}
}

func TestWaitAllowance(t *testing.T) {
	for _, c := range []struct {
		ceiling time.Duration
		want    string
	}{
		{time.Hour, "waiting for it, up to 1h0m0s"},
		{1500 * time.Millisecond, "waiting for it, up to 1.5s"},
		{299*time.Millisecond + 400*time.Microsecond, "waiting for it, up to 299ms"},
		{time.Nanosecond, "no wait left in this start's --cleanup-wait-timeout"},
	} {
		if got := waitAllowance(c.ceiling); got != c.want {
			t.Errorf("%s: %q, want %q", c.ceiling, got, c.want)
		}
	}
}

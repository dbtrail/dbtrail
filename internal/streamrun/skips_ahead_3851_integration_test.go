//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The record of dropped changes is saved on its own when it changed, and
// only then (#3851).
func TestSaveSkipsAhead_3851(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	skips := parser.NewSkipCounters(nil)
	state := &streamState{mode: "position", binlogFile: "binlog.000001", binlogPos: 4, serverID: 100, skips: skips}

	// No row yet: nothing to update, and no error.
	skips.RecordSkipAttributed(parser.SkipColumnCountMismatch, parser.SkipAttribution{File: "binlog.000001", Pos: 100, Schema: "s", Table: "t"})
	if err := saveSkipsAhead(db, state); err != nil {
		t.Fatalf("with no stream_state row: %v", err)
	}
	if err := saveCheckpoint(db, state); err != nil {
		t.Fatal(err)
	}
	stored := func() string {
		t.Helper()
		var raw sql.NullString
		if err := db.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		return raw.String
	}
	if !strings.Contains(stored(), `"pos": 100`) && !strings.Contains(stored(), `"pos":100`) {
		t.Fatalf("the checkpoint did not save the drop: %s", stored())
	}

	// Nothing recorded since the checkpoint: the stored document is left
	// alone, even one changed behind capture's back.
	testutil.MustExec(t, db, `UPDATE stream_state SET capture_skips = '{}' WHERE id = 1`)
	if err := saveSkipsAhead(db, state); err != nil {
		t.Fatal(err)
	}
	if got := stored(); got != "{}" {
		t.Errorf("with nothing new recorded the document was written again: %s", got)
	}

	// A new drop is saved without a checkpoint, and the position stays.
	skips.RecordSkipAttributed(parser.SkipColumnCountMismatch, parser.SkipAttribution{File: "binlog.000001", Pos: 700, Schema: "s", Table: "t"})
	state.binlogPos = 9999
	if err := saveSkipsAhead(db, state); err != nil {
		t.Fatal(err)
	}
	if got := stored(); !strings.Contains(strings.ReplaceAll(got, " ", ""), `"pos":700`) {
		t.Errorf("the new drop was not saved: %s", got)
	}
	var pos uint64
	if err := db.QueryRow(`SELECT binlog_position FROM stream_state WHERE id = 1`).Scan(&pos); err != nil || pos != 4 {
		t.Errorf("the saved position = %d (%v), want it left at 4", pos, err)
	}
}

// A reader that sees a row in the index sees every drop capture recorded
// before that row: the drop is saved before the row is written, not at the
// next checkpoint (an hour away here).
func TestStreamLoop_savesADropBeforeTheRowsAfterIt_3851(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-01-01 00:00:00", "testdb", "orders", "id", 1, "PRI", "int", "NO")

	skips := parser.NewSkipCounters(nil)
	state := &streamState{mode: "position", binlogFile: "binlog.000001", binlogPos: 4, serverID: 1, skips: skips}
	if err := saveCheckpoint(db, state); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan parser.Event, 4)
	done := make(chan error, 1)
	go func() {
		done <- streamLoop(ctx, events, indexer.New(db, 10), db, time.Hour, state, observe.ForSource("test"), nil)
	}()

	// As the parser does: the drop is recorded, then the events after it sent.
	skips.RecordSkipAttributed(parser.SkipColumnCountMismatch, parser.SkipAttribution{File: "binlog.000001", Pos: 100, Schema: "testdb", Table: "orders"})
	events <- parser.Event{BinlogFile: "binlog.000001", StartPos: 100, EndPos: 200, Timestamp: time.Now().UTC(),
		Schema: "testdb", Table: "orders", EventType: parser.EventInsert, PKValues: "1", RowAfter: map[string]any{"id": int64(1)}}
	events <- parser.Event{BinlogFile: "binlog.000001", EndPos: 250, EventType: parser.EventCommit}

	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		var n int
		var raw sql.NullString
		if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM binlog_events), capture_skips FROM stream_state WHERE id = 1`).Scan(&n, &raw); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			if !strings.Contains(raw.String, parser.SkipColumnCountMismatch) {
				t.Errorf("the row after the drop is in the index and the stored record of dropped changes is %s", raw.String)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the row never reached the index")
		}
	}
	close(events)
	if err := <-done; err != nil {
		t.Fatalf("streamLoop: %v", err)
	}
}

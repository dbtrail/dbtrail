//go:build integration

package reconstruct

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A DELETE as capture writes it is held slimmed. Each condition slim checks
// is about how capture spells a change (its start and end position, its LSN
// as binlog_file, the fields the index hands back); were one of them to stop
// holding for a change of capture, deleted keys would weigh what they did
// before and nothing else would say so. So: pgoutput messages through
// pgcapture's decoder, the events through the indexer into a real index,
// read back as the tail's source reads them, into a tail. A table whose old
// rows are whole (REPLICA IDENTITY FULL) and one whose old rows are the key
// only (the default).
func TestPGGone_aDeleteAsCaptureWritesIt(t *testing.T) {
	ctx := context.Background()
	db, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	resolve := func(_ uint32, _, _ string) ([]metadata.ColumnMeta, error) {
		return []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true}}, nil
	}
	d := pgcapture.NewDecoder(resolve, event.Filters{}, nil)
	text := func(s string) *pglogrepl.TupleDataColumn {
		return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Length: uint32(len(s)), Data: []byte(s)}
	}
	null := &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
	row := func(cols ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
		return &pglogrepl.TupleData{ColumnNum: uint16(len(cols)), Columns: cols}
	}
	var evs []event.Event
	decode := func(msg pglogrepl.Message) {
		t.Helper()
		ev, emit, err := d.Decode(msg)
		if err != nil {
			t.Fatalf("Decode(%T): %v", msg, err)
		}
		if emit && (ev.EventType == event.EventInsert || ev.EventType == event.EventUpdate || ev.EventType == event.EventDelete) {
			evs = append(evs, ev)
		}
	}
	tables := map[uint32]string{1: "orders", 2: "items"}
	for oid, identity := range map[uint32]uint8{1: 'f', 2: 'd'} {
		decode(&pglogrepl.RelationMessage{RelationID: oid, Namespace: "mydb", RelationName: tables[oid], ReplicaIdentity: identity, ColumnNum: 2,
			Columns: []*pglogrepl.RelationMessageColumn{{Flags: 1, Name: "id", DataType: 25}, {Name: "status", DataType: 25}}})
	}
	at := time.Now().UTC().Truncate(time.Second)
	txn := func(lsn pglogrepl.LSN, msgs ...pglogrepl.Message) {
		decode(&pglogrepl.BeginMessage{FinalLSN: lsn, CommitTime: at})
		for _, m := range msgs {
			decode(m)
		}
		decode(&pglogrepl.CommitMessage{CommitLSN: lsn, TransactionEndLSN: lsn + 8, CommitTime: at})
	}
	txn(0x1000,
		&pglogrepl.InsertMessage{RelationID: 1, Tuple: row(text("7"), text("a"))},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: row(text("7"), text("a"))})
	txn(0x2000,
		&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeOld, OldTuple: row(text("7"), text("a"))},
		&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey, OldTuple: row(text("7"), null)})
	if len(evs) != 4 {
		t.Fatalf("decoded %d row events, want 4", len(evs))
	}
	if _, err := indexer.New(db, 100).InsertBatch(evs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	_, md := writePGTailBase(t, t.TempDir(), nil)
	engine := query.New(db)
	for _, table := range []string{"orders", "items"} {
		rows, err := engine.Fetch(ctx, query.Options{Schema: "mydb", Table: table})
		if err != nil {
			t.Fatalf("Fetch %s: %v", table, err)
		}
		if len(rows) != 2 || rows[1].EventType != event.EventDelete {
			t.Fatalf("%s: read back %d rows, want an INSERT and a DELETE", table, len(rows))
		}
		for i := range rows {
			if !PGTailEvent(&rows[i]) {
				t.Fatalf("%s: row %d has no LSN: %q:%d", table, i, rows[i].BinlogFile, rows[i].StartPos)
			}
		}
		slim, whole := pgTailPair(t, md, "mydb", table, pgTailCols, pkColsIntID())
		for _, tail := range []*PGTail{slim, whole} {
			if err := tail.Apply(rows); err != nil {
				t.Fatalf("%s: Apply: %v", table, err)
			}
		}
		if len(slim.gone) != 1 || len(slim.fold.Changes) != 0 {
			t.Fatalf("%s: the DELETE as capture wrote it is not slimmed: %d gone, %d held whole (%+v)",
				table, len(slim.gone), len(slim.fold.Changes), slim.fold.Changes["7"])
		}
		got, _ := slim.change("7")
		if !reflect.DeepEqual(got, whole.fold.Changes["7"]) {
			t.Fatalf("%s: slimmed %+v, held whole %+v", table, *got, *whole.fold.Changes["7"])
		}
		dir := t.TempDir()
		a, b := filepath.Join(dir, "slim.parquet"), filepath.Join(dir, "whole.parquet")
		if _, err := slim.WriteFile(a); err != nil {
			t.Fatal(err)
		}
		if _, err := whole.WriteFile(b); err != nil {
			t.Fatal(err)
		}
		ab, _ := os.ReadFile(a)
		bb, _ := os.ReadFile(b)
		if !bytes.Equal(ab, bb) {
			t.Fatalf("%s: the files differ", table)
		}
	}
}

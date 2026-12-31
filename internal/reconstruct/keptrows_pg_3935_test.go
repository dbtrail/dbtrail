package reconstruct

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A PostgreSQL row is kept as the text the source sent, every column; an
// earlier file's row wins over the same delete read again, and a row
// PostgreSQL sent in part is not kept.
func TestKeptRows_postgres_3935(t *testing.T) {
	const s1, s2 = "2026-01-01T00-00-00Z", "2026-01-01T00-05-00Z"
	root := t.TempDir()
	rel := changedFileRel()
	enc, err := rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	row := func(id uint64, sec int, pk, note, qty string) query.ResultRow {
		ev := deleteEvent3935(id, sec, 0, "")
		ev.PKValues, ev.RowBefore = pk, map[string]any{"id": pk, "note": note, "qty": qty, "tag": nil}
		return ev
	}
	stage := func(snapshot string, page ...query.ResultRow) *keptSink {
		t.Helper()
		sink := newKeptSink(baseline.KeptStagingDir(root, snapshot), "mydb", "orders", enc, pgPK())
		for i := range page {
			if err := sink.add(&page[i]); err != nil {
				t.Fatal(err)
			}
		}
		if err := sink.close(); err != nil {
			t.Fatal(err)
		}
		if _, err := CommitKeptRows(context.Background(), root, snapshot); err != nil {
			t.Fatal(err)
		}
		return sink
	}
	stage(s1, row(1, 1, "1", "a", "007"), row(2, 2, "2", "b", "8"))
	part := row(5, 9, "9", "z", "1")
	part.RowBefore["note"] = notCaptured()
	sink := stage(s2, row(1, 1, "1", "again", "0"), row(3, 5, "2", "later", "9"), row(4, 6, "3", "c", "3"), part)
	if sink.partial != 1 {
		t.Errorf("%d rows counted as sent in part, want 1", sink.partial)
	}
	if got, want := keptRows3935(t, root, "id, note, qty, coalesce(tag, 'null')"), "1/a/007/null 2/later/9/null 3/c/3/null"; got != want {
		t.Fatalf("kept %q, want %q", got, want)
	}
}

// A column renamed while no update kept rows is found by its number in every
// snapshot since the last one that kept, under each name it had.
func TestPGKeptRenames_3935(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(min int) time.Time { return base.Add(time.Duration(min) * time.Minute) }
	encode := func(oid uint32, note string) string {
		rel := changedFileRel()
		rel.OID, rel.Columns[1].Name = oid, note
		enc, err := rel.Encode()
		if err != nil {
			t.Fatal(err)
		}
		return enc
	}
	snapshot := func(min int, oid uint32, note string) {
		t.Helper()
		w, err := baseline.NewWriter(filepath.Join(root, SnapshotDirName(at(min)), "public", "orders.parquet"),
			[]baseline.Column{{Name: "id", RawText: true}}, baseline.WriterConfig{Compression: "none",
				Metadata: map[string]string{baseline.MetaKeyPGRelation: encode(oid, note)}})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	snapshot(0, 9000, "older") // before the last update that kept
	snapshot(5, 9000, "note")
	snapshot(10, 9000, "obs")
	snapshot(15, 9000, "obs2")
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	ask := func(oid uint32, now string, through int) string {
		logs.Reset()
		return fmt.Sprint(pgKeptRenames(context.Background(), root, "public", "orders", encode(oid, now), at(through), at(15)))
	}
	if got := ask(9000, "obs2", 5); got != "[{obs obs2} {note obs2}]" || logs.Len() != 0 {
		t.Errorf("renames %s, log %s", got, logs.String())
	}
	if got := ask(9001, "obs2", 5); got != "[]" {
		t.Errorf("a table created again: %s", got)
	}
	if got := ask(9000, "obs2", -5); got != "[{obs obs2} {note obs2} {older obs2}]" || logs.Len() == 0 {
		t.Errorf("a snapshot that is gone: %s, log %q", got, logs.String())
	}
}

package reconstruct

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A deleted key's change is held as a pgGone in place of its ResultRow. What
// these tests hold it to: nothing a tail answers moves (each compares a tail
// that slims against one that keeps every change whole, keepGone), and the
// heap it takes for a deleted key is smaller, and still not above Bytes.

// ─── the record ─────────────────────────────────────────────────────────────

// slim compares every field of query.ResultRow by name: one added to it must
// be looked at there, or a DELETE carrying it would come back without it.
func TestPGGone_everyFieldOfTheChangeIsLookedAt(t *testing.T) {
	var got []string
	rt := reflect.TypeOf(query.ResultRow{})
	for i := range rt.NumField() {
		got = append(got, rt.Field(i).Name)
	}
	want := []string{"EventID", "BinlogFile", "StartPos", "EndPos", "EventTimestamp", "GTID", "ConnectionID", "SchemaName", "TableName",
		"EventType", "PKValues", "ChangedColumns", "RowBefore", "RowAfter", "SchemaVersion", "QueryText", "QueryHash", "CommitTsUS",
		"KeySpanFirst", "KeySpanLast", "BeforeOrder"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("query.ResultRow's fields are now %v; see what slim and pgGone.change must do with the new one, then update this list", got)
	}
}

// pgTailPair is two tails of the same table: one that slims its deleted keys
// and one that keeps every change whole, as before.
func pgTailPair(t testing.TB, md baseline.DumpMetadata, schema, table string, cols []string, pk []metadata.ColumnMeta) (slim, whole *PGTail) {
	t.Helper()
	var err error
	if slim, err = NewPGTail(schema, table, md, cols, pk, nil); err != nil {
		t.Fatal(err)
	}
	if whole, err = NewPGTail(schema, table, md, cols, pk, nil); err != nil {
		t.Fatal(err)
	}
	whole.keepGone = true
	return slim, whole
}

// What the record gives back is the change the whole tail holds, field for
// field, a time in another zone and a schema version included.
func TestPGGone_givesBackTheChange(t *testing.T) {
	_, md := writePGTailBase(t, t.TempDir(), nil)
	slim, whole := pgTailPair(t, md, "mydb", "orders", pgTailCols, pkColsIntID())
	del := pgDel(7, 0x900, "5")
	del.EventTimestamp = time.Date(2026, 12, 4, 17, 10, 0, 123456789, time.FixedZone("x", -5*3600))
	del.SchemaVersion = 42
	gtid := "dropped by the fold"
	del.GTID = &gtid
	for _, tail := range []*PGTail{slim, whole} {
		if err := tail.Apply([]query.ResultRow{pgIns(6, 0x800, "5", "a"), del}); err != nil {
			t.Fatal(err)
		}
	}
	if len(slim.gone) != 1 || len(slim.fold.Changes) != 0 || len(whole.gone) != 0 {
		t.Fatalf("slim holds %d gone and %d whole changes, the whole tail %d gone", len(slim.gone), len(slim.fold.Changes), len(whole.gone))
	}
	got, _ := slim.change("5")
	if want := whole.fold.Changes["5"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("the record gives back\n%+v\nwant\n%+v", *got, *want)
	}
}

// A DELETE the record cannot give back stays whole: here a change whose end
// position is not its start, which capture never writes.
func TestPGGone_keepsWhatItCannotGiveBack(t *testing.T) {
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail := newTestPGTail(t, md)
	del := pgDel(7, 0x900, "5")
	del.EndPos = 0x901
	if err := tail.Apply([]query.ResultRow{del}); err != nil {
		t.Fatal(err)
	}
	if len(tail.gone) != 0 || tail.fold.Changes["5"] == nil || tail.fold.Changes["5"].EndPos != 0x901 {
		t.Fatalf("%d gone, change %+v", len(tail.gone), tail.fold.Changes["5"])
	}
}

// ─── the edge cases, slimmed against whole ──────────────────────────────────

// pgTailStep is a page to apply or a step to take.
type pgTailStep struct {
	pages []query.ResultRow
	op    string // "file", "delta", "since:<id>", "prune:<lsn>:<id>", "keep:<lsn>:<id>", "wants", "give"
}

// pgTailOutcome is what a tail answers through a script: each page applied,
// then each step's result, with the bytes of every file written.
// "give" hands GiveCopyValues the keys and columns the last "wants" asked
// for, which pages since may have deleted, with the rows of copyRows.
func pgTailOutcome(t testing.TB, tail *PGTail, dir string, copyRows map[string]map[string]any, steps []pgTailStep) string {
	t.Helper()
	var b strings.Builder
	var askedKeys, askedCols []string
	for i, s := range steps {
		if s.pages != nil {
			if err := tail.Apply(pgCopyPage(s.pages)); err != nil {
				fmt.Fprintf(&b, "%d apply: %v\n", i, err)
				return b.String()
			}
		}
		path := filepath.Join(dir, fmt.Sprintf("%d.parquet", i))
		var rows int64
		var err error
		var id, lsn uint64
		switch {
		case s.op == "":
			continue
		case s.op == "file":
			rows, err = tail.WriteFile(path)
		case s.op == "delta":
			rows, err = tail.WriteDelta(path)
		case s.op == "wants":
			askedKeys, askedCols = tail.CopyWants()
			fmt.Fprintf(&b, "%d wants %q %q\n", i, askedKeys, askedCols)
			continue
		case s.op == "give":
			rows := map[string]map[string]*string{}
			for _, k := range askedKeys {
				if r, ok := copyRows[k]; ok {
					rows[k] = map[string]*string{}
					for _, c := range askedCols {
						if v, ok := r[c].(string); ok {
							rows[k][c] = &v
						}
					}
				}
			}
			given, refusal := tail.GiveCopyValues(askedKeys, askedCols, rows)
			fmt.Fprintf(&b, "%d give %q %q: given %d refusal %q dirty %d\n", i, askedKeys, askedCols, given, refusal, tail.Dirty())
			continue
		case strings.HasPrefix(s.op, "since:"):
			fmt.Sscanf(s.op, "since:%d", &id)
			rows, err = tail.WriteSince(path, id)
		case strings.HasPrefix(s.op, "prune:"):
			fmt.Sscanf(s.op, "prune:%d:%d", &lsn, &id)
			var n int
			n, err = tail.PruneThrough(PGTailPos(lsn), id)
			rows = int64(n)
		case strings.HasPrefix(s.op, "keep:"):
			fmt.Sscanf(s.op, "keep:%d:%d", &lsn, &id)
			var n int
			n, err = tail.PruneKeepingChain(PGTailPos(lsn), id)
			rows = int64(n)
		default:
			t.Fatalf("no step %q", s.op)
		}
		sum := "-"
		if raw, rerr := os.ReadFile(path); rerr == nil {
			sum = fmt.Sprintf("%x", sha256.Sum256(raw))
		}
		var refusal *TailRefusal
		fmt.Fprintf(&b, "%d %s: rows %d err %v refusal %v open %v file %s keys %d dirty %d last %d high %d\n", i, s.op, rows, err,
			errors.As(err, &refusal), errors.Is(err, ErrPGTailTxnOpen), sum, tail.Keys(), tail.Dirty(), tail.LastEventID(), tail.WrittenHigh())
	}
	return b.String()
}

// pgCopyPage is page with images of its own, so two tails never share one.
func pgCopyPage(page []query.ResultRow) []query.ResultRow {
	return p3447Copy([][]query.ResultRow{page})[0]
}

// checkPGTailPair runs steps through a tail that slims and one that does not
// and wants the same answers, files byte for byte; it returns the tail that
// slims.
func checkPGTailPair(t *testing.T, steps []pgTailStep) (*PGTail, string) {
	t.Helper()
	_, md := writePGTailBase(t, t.TempDir(), nil, [2]string{"1", "one"}, [2]string{"5", "five"})
	slim, whole := pgTailPair(t, md, "mydb", "orders", pgTailCols, pkColsIntID())
	slim.AwaitCopyValues()
	whole.AwaitCopyValues()
	copyRows := map[string]map[string]any{"1": {"id": "1", "status": "one"}, "5": {"id": "5", "status": "five"}}
	got := pgTailOutcome(t, slim, t.TempDir(), copyRows, steps)
	want := pgTailOutcome(t, whole, t.TempDir(), copyRows, steps)
	if got != want {
		t.Fatalf("a tail that slims its deleted keys answers\n%s\none that does not\n%s", got, want)
	}
	checkGoneHoldsNothingElse(t, slim)
	t.Logf("%s", got)
	return slim, got
}

// checkGoneHoldsNothingElse: a key in gone is in no other record of the
// tail that reads its change (slim's comment says why none can be).
func checkGoneHoldsNothingElse(t testing.TB, tail *PGTail) {
	t.Helper()
	for k := range tail.gone {
		_, whole := tail.fold.Changes[k]
		_, carried := tail.fold.pgSrc[k]
		_, packed := tail.packed[k]
		_, wants := tail.wants[k]
		if whole || carried || packed || wants {
			t.Fatalf("key %q is gone and also held whole %v, with a value carried %v, packed %v, waiting on the copy %v", k, whole, carried, packed, wants)
		}
	}
}

func pgTailSteps(ops ...any) []pgTailStep {
	var out []pgTailStep
	for _, o := range ops {
		switch v := o.(type) {
		case []query.ResultRow:
			out = append(out, pgTailStep{pages: v})
		case string:
			out = append(out, pgTailStep{op: v})
		}
	}
	return out
}

type pgPage = []query.ResultRow

// A key the tail held with its row (put away, packed) and then deleted: the
// row goes, the key is held as gone, and the file says deleted.
func TestPGGone_deleteOfAKeyHeldWithItsRow(t *testing.T) {
	slim, _ := checkPGTailPair(t, pgTailSteps(
		pgPage{pgIns(10, 0x700, "9", "nine"), pgUpd(11, 0x710, "1", "1", "ONE")}, "file",
		pgPage{pgDel(12, 0x720, "9"), pgDel(13, 0x720, "1")}, "delta", "file"))
	if len(slim.gone) != 2 || len(slim.packed) != 0 {
		t.Fatalf("%d gone, %d packed", len(slim.gone), len(slim.packed))
	}
}

// Inserted, deleted and inserted again: on one page, across pages, and back
// once more.
func TestPGGone_insertDeleteInsert(t *testing.T) {
	slim, _ := checkPGTailPair(t, pgTailSteps(
		pgPage{pgIns(10, 0x700, "9", "a"), pgDel(11, 0x710, "9"), pgIns(12, 0x720, "9", "b")}, "file",
		pgPage{pgDel(13, 0x730, "9")}, "delta",
		pgPage{pgIns(14, 0x740, "9", "c")}, "delta",
		pgPage{pgDel(15, 0x750, "9")}, "since:13", "file"))
	if len(slim.gone) != 1 {
		t.Fatalf("%d gone", len(slim.gone))
	}
}

// A change that committed before a DELETE the tail holds as gone, arriving
// after it (an UPDATE, an INSERT, the INSERT half of a change of key whose
// new key is the deleted one): the DELETE stays the key's last change. A
// change after it, in another transaction, takes its place.
func TestPGGone_orderedAgainstTheDeleteItHolds(t *testing.T) {
	checkPGTailPair(t, pgTailSteps(
		pgPage{pgDel(20, 0x900, "5"), pgDel(21, 0x900, "1")}, "file",
		pgPage{pgUpd(5, 0x800, "5", "5", "older")}, "delta",
		pgPage{pgIns(6, 0x800, "7", "x")}, pgPage{pgUpd(7, 0x810, "7", "1", "moved")}, "delta",
		pgPage{pgIns(30, 0xa00, "5", "back"), pgUpd(31, 0xa10, "5", "5", "updated")}, "delta", "file"))
}

// The key-change case on its own: the new key is gone, the change committed
// before. Without the new key brought back the fold would file the INSERT
// half over nothing, and the deleted row would come back.
func TestPGGone_keyChangeOntoAGoneKey(t *testing.T) {
	slim, _ := checkPGTailPair(t, pgTailSteps(
		pgPage{pgDel(20, 0x900, "1")}, "file",
		pgPage{pgIns(6, 0x800, "7", "x"), pgUpd(7, 0x810, "7", "1", "moved")}, "delta"))
	if got, _ := slim.change("1"); got == nil || got.EventType != event.EventDelete || got.EventID != 20 {
		t.Fatalf("key 1's last change is %+v, want the DELETE", got)
	}
}

// A DELETE in a transaction delivered a second time, the second delivery not
// whole yet: the write waits the same, and then goes the same.
func TestPGGone_deleteInATransactionDeliveredAgain(t *testing.T) {
	const lsn = 0x700
	upd := func(id uint64) query.ResultRow {
		return pgEv(id, lsn, event.EventUpdate, pgImg("5", "a"), pgImg("5", "b"))
	}
	del := func(id uint64) query.ResultRow { return pgEv(id, lsn, event.EventDelete, pgImg("5", "b"), nil) }
	slim, out := checkPGTailPair(t, pgTailSteps(
		pgPage{upd(10), del(11)}, "file",
		pgPage{upd(12)}, "delta",
		pgPage{del(13)}, "delta"))
	lines := strings.Split(out, "\n")
	if len(slim.gone) != 1 || !strings.Contains(lines[1], "open true") || !strings.Contains(lines[2], "open false") || !strings.Contains(lines[2], "err <nil>") {
		t.Fatalf("%d gone; want the first delta to wait for the delivery and the second to go:\n%s", len(slim.gone), out)
	}
}

// A large value PostgreSQL did not send, then the row deleted: the key whose
// change carries a value from another one is never slimmed, and the answers
// are the same either way, the copy's wants included.
func TestPGGone_deleteWithALargeValueCarried(t *testing.T) {
	unsentUpd := func(id, lsn uint64) query.ResultRow {
		return pgEv(id, lsn, event.EventUpdate, keyOnly("5"), map[string]any{"id": "5", "status": unsent()})
	}
	_, out := checkPGTailPair(t, pgTailSteps(
		pgPage{unsentUpd(10, 0x700)}, "wants",
		pgPage{pgDel(11, 0x710, "5")}, "give", "wants", "file",
		pgPage{pgDel(21, 0x900, "1")}, pgPage{unsentUpd(20, 0x800)}, "wants", "delta",
		pgPage{unsentUpd(30, 0xa00)}, "wants", "give", "delta"))
	// The read of the copy asked for before the DELETE gives nothing to the
	// deleted key, and refuses nothing.
	if !strings.Contains(out, `give ["5"] ["status"]: given 0 refusal ""`) {
		t.Fatalf("the reads of the copy are not the ones this case is about:\n%s", out)
	}
}

// Prunes over gone keys: dropped by LSN and by id, the chain kept or not.
func TestPGGone_prunes(t *testing.T) {
	checkPGTailPair(t, pgTailSteps(
		pgPage{pgDel(10, 0x700, "1"), pgDel(11, 0x800, "5"), pgIns(12, 0x900, "9", "n")}, "file",
		fmt.Sprintf("keep:%d:0", 0x800), "delta",
		pgPage{pgDel(13, 0xa00, "9")}, "delta",
		fmt.Sprintf("prune:%d:12", 0x900), "file"))
}

// Bytes counts a slimmed key's own bytes: a long key counts at least its
// length beside the record.
func TestPGGone_bytesCountTheKey(t *testing.T) {
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail := newTestPGTail(t, md)
	key := strings.Repeat("k", 400)
	if err := tail.Apply([]query.ResultRow{pgDel(7, 0x900, key)}); err != nil {
		t.Fatal(err)
	}
	if len(tail.gone) != 1 {
		t.Fatalf("%d gone", len(tail.gone))
	}
	if got, least := tail.goneBytes(), int64(pgGoneEntryBytes+len(key)); got < least {
		t.Fatalf("a slimmed key of %d bytes counts %d, below %d", len(key), got, least)
	}
}

// WriteSince writes the keys whose last change is after the id, and only
// those (beside the changed ones): a key whose change is the id itself is in
// the earlier file already. Slimmed keys and keys held whole alike.
func TestPGGone_writeSinceWritesOnlyWhatIsAfter(t *testing.T) {
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail := newTestPGTail(t, md)
	if err := tail.Apply([]query.ResultRow{pgDel(10, 0x700, "1"), pgIns(11, 0x710, "9", "n"), pgDel(12, 0x720, "5")}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := tail.WriteFile(filepath.Join(dir, "0.parquet")); err != nil {
		t.Fatal(err)
	}
	if len(tail.gone) != 2 || len(tail.fold.Changes) != 1 {
		t.Fatalf("%d gone, %d whole", len(tail.gone), len(tail.fold.Changes))
	}
	for i, c := range []struct {
		after uint64
		rows  int64
	}{{12, 0}, {11, 1}, {10, 2}, {9, 3}} {
		rows, err := tail.WriteSince(filepath.Join(dir, fmt.Sprintf("%d.parquet", i+1)), c.after)
		if err != nil || rows != c.rows {
			t.Errorf("WriteSince(%d): %d rows, %v; want %d", c.after, rows, err, c.rows)
		}
	}
}

// A key to write that the tail does not hold is an internal error, not a
// crash: in watch a crash stops capture.
func TestPGGone_writeOfAKeyNotHeldIsAnError(t *testing.T) {
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail := newTestPGTail(t, md)
	if err := tail.Apply([]query.ResultRow{pgDel(10, 0x700, "1")}); err != nil {
		t.Fatal(err)
	}
	_, err := tail.write(filepath.Join(t.TempDir(), "0.parquet"), []string{"1", "nope"})
	if err == nil || !strings.Contains(err.Error(), `internal: key "nope"`) {
		t.Fatalf("write of a key not held: %v", err)
	}
}

// ─── random histories ───────────────────────────────────────────────────────

// Random histories through a tail that slims and one that does not, with
// writes and prunes between pages: the same answers, files byte for byte.
func TestPGGone_randomHistories(t *testing.T) {
	n := p3447Count("BT_PGGONE_HISTORIES", 400)
	var goneAny, steps int
	for seed := range n {
		r := rand.New(rand.NewPCG(3520, uint64(seed)))
		h := p3447Gen(r, seed%5 == 0, seed%2 == 0)
		dir := t.TempDir()
		md, err := baseline.ReadParquetMetadata(p3447WriteBase(t, dir, h.base))
		if err != nil {
			t.Fatal(err)
		}
		var script []pgTailStep
		ops := []string{"file", "delta", "delta", "wants", "give"}
		for i, p := range h.pages {
			script = append(script, pgTailStep{pages: p})
			if r.IntN(2) == 0 {
				script = append(script, pgTailStep{op: ops[r.IntN(len(ops))]})
			}
			switch r.IntN(10) {
			case 0:
				script = append(script, pgTailStep{op: fmt.Sprintf("since:%d", r.IntN(i+3))})
			case 1:
				script = append(script, pgTailStep{op: fmt.Sprintf("prune:%d:%d", 0x1000+r.IntN(60), r.IntN(30))}, pgTailStep{op: "file"})
			case 2:
				script = append(script, pgTailStep{op: "file"}, pgTailStep{op: fmt.Sprintf("keep:%d:0", 0x1000+r.IntN(60))})
			}
		}
		script = append(script, pgTailStep{op: "file"})
		slim, whole := pgTailPair(t, md, "public", "t", p3447Cols, p3447PK())
		if seed%3 == 0 {
			slim.AwaitCopyValues()
			whole.AwaitCopyValues()
		}
		got := pgTailOutcome(t, slim, t.TempDir(), h.base, script)
		want := pgTailOutcome(t, whole, t.TempDir(), h.base, script)
		if got != want {
			t.Fatalf("seed %d:\n got %s\nwant %s", seed, got, want)
		}
		checkGoneHoldsNothingElse(t, slim)
		if len(slim.gone) > 0 {
			goneAny++
		}
		steps += len(script)
	}
	t.Logf("%d histories, %d steps, %d ending with a deleted key slimmed", n, steps, goneAny)
	if goneAny < n/4 {
		t.Fatalf("only %d of %d histories slimmed a key", goneAny, n)
	}
}

// ─── memory ─────────────────────────────────────────────────────────────────

// olCols is a table shaped like TPROC-C's order_line: ten columns, a key of
// four.
var olCols = []string{"ol_w_id", "ol_d_id", "ol_o_id", "ol_number", "ol_i_id", "ol_delivery_d", "ol_amount", "ol_supply_w_id", "ol_quantity", "ol_dist_info"}

func olPKCols() []metadata.ColumnMeta {
	return []metadata.ColumnMeta{
		{Name: "ol_w_id", OrdinalPosition: 1, IsPK: true, DataType: "int"},
		{Name: "ol_d_id", OrdinalPosition: 2, IsPK: true, DataType: "int"},
		{Name: "ol_o_id", OrdinalPosition: 3, IsPK: true, DataType: "int"},
		{Name: "ol_number", OrdinalPosition: 4, IsPK: true, DataType: "int"},
	}
}

// newOLTail is an empty tail of an order_line copy with no rows.
func newOLTail(t testing.TB) *PGTail {
	t.Helper()
	rel := baseline.PGRelation{OID: 16600, PrimaryKey: olCols[:4]}
	for i, c := range olCols {
		rel.Columns = append(rel.Columns, baseline.PGColumn{Name: c, TypeOID: 25, TypeMod: -1, Type: "text", NotNull: i < 4, Ordinal: i + 1})
	}
	enc, err := rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{
		baseline.MetaKeySnapshotTimestamp: "2026-11-16T00:00:00Z",
		baseline.MetaKeyLSN:               fmt.Sprint(0x500),
		baseline.MetaKeyPGRelation:        enc,
		baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
		baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
	}
	path := filepath.Join(t.TempDir(), "order_line.parquet")
	w, err := baseline.NewWriter(path, rawTextColumns(olCols), baseline.WriterConfig{Compression: "none", RowGroupSize: 100, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	footer, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := NewPGTail("tpcc", "order_line", footer, olCols, olPKCols(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return tail
}

// olKey is the four key columns of the i-th order line.
func olKey(i int) []string {
	return []string{fmt.Sprint(1 + i%200), fmt.Sprint(1 + (i/200)%10), fmt.Sprint(3001 + i/2000), fmt.Sprint(1 + i%15)}
}

// olRow is a whole order_line row of key i.
func olRow(i int, amount string) map[string]any {
	k := olKey(i)
	return map[string]any{
		"ol_w_id": k[0], "ol_d_id": k[1], "ol_o_id": k[2], "ol_number": k[3],
		"ol_i_id": fmt.Sprint(10000 + i%90000), "ol_delivery_d": "2026-12-04 17:10:00.123456",
		"ol_amount": amount, "ol_supply_w_id": k[0], "ol_quantity": "5",
		"ol_dist_info": "abcdefghijklmnopqrstuvwx",
	}
}

// olEvent is a change of key i, as capture hands it: the row's text, its own
// strings, a GTID and the like that the fold drops.
func olEvent(id uint64, lsn uint64, typ event.EventType, i int) query.ResultRow {
	gtid, conn, commit := lsnText(lsn), uint32(id), uint64(id)
	ev := query.ResultRow{
		EventID: id, BinlogFile: lsnText(lsn), StartPos: lsn, EndPos: lsn, EventTimestamp: foldBase,
		GTID: &gtid, ConnectionID: &conn, CommitTsUS: &commit,
		SchemaName: "tpcc", TableName: "order_line", EventType: typ, PKValues: pgdelta.KeyOf(olKey(i)),
	}
	switch typ {
	case event.EventInsert:
		ev.RowAfter = olRow(i, "10.00")
	case event.EventUpdate:
		ev.RowBefore, ev.RowAfter = olRow(i, "10.00"), olRow(i, "12.50")
		ev.ChangedColumns = []string{"ol_amount"}
	case event.EventDelete:
		ev.RowBefore = olRow(i, "10.00")
	}
	return ev
}

// olApply folds n changes of keys first..first+n-1 into tail, a page of
// 5000 at a time: deletes all in one transaction (one LSN), as a DELETE of a
// million rows is, and updates each in its own.
func olApply(t testing.TB, tail *PGTail, typ event.EventType, first, n int, id *uint64, lsn *uint64) {
	t.Helper()
	const page = 5000
	if typ == event.EventDelete {
		*lsn++
	}
	for at := first; at < first+n; at += page {
		p := make([]query.ResultRow, 0, page)
		for i := at; i < min(at+page, first+n); i++ {
			*id++
			if typ != event.EventDelete {
				*lsn++
			}
			p = append(p, olEvent(*id, *lsn, typ, i))
		}
		if err := tail.Apply(p); err != nil {
			t.Fatal(err)
		}
	}
}

// olHeld is the heap a tail of keys changes of type typ holds, a key, and
// what its Bytes says, a key.
func olHeld(t testing.TB, keys int, typ event.EventType, keepGone bool) (heap, est int64) {
	t.Helper()
	var id, lsn uint64 = 0, 0x1000
	before := pgHeapBytes()
	tail := newOLTail(t)
	tail.keepGone = keepGone
	olApply(t, tail, typ, 0, keys, &id, &lsn)
	heap = (pgHeapBytes() - before) / int64(keys)
	est = tail.Bytes() / int64(keys)
	if tail.Keys() != keys {
		t.Fatalf("%d keys, want %d", tail.Keys(), keys)
	}
	runtime.KeepAlive(tail)
	return heap, est
}

// A deleted key takes less of the heap slimmed than whole, by most of the
// ResultRow it no longer holds, and Bytes is not below the heap it takes.
func TestPGGone_deletedKeyHeap(t *testing.T) {
	const keys = 50_000
	var seen []string
	for range 3 {
		slimHeap, slimEst := olHeld(t, keys, event.EventDelete, false)
		wholeHeap, _ := olHeld(t, keys, event.EventDelete, true)
		seen = append(seen, fmt.Sprintf("slim %d B/key (Bytes %d), whole %d B/key", slimHeap, slimEst, wholeHeap))
		if wholeHeap-slimHeap >= 150 && slimEst >= slimHeap {
			t.Logf("%s", strings.Join(seen, "; "))
			return
		}
	}
	t.Fatalf("a deleted key is not 150 bytes smaller slimmed, or Bytes counts less than it holds, in every reading: %s", strings.Join(seen, "; "))
}

// Bytes is never below Keys times the floor the PostgreSQL keys bound is
// derived from, whatever the tail holds.
func TestPGTail_bytesNotBelowTheKeyFloor(t *testing.T) {
	for _, typ := range []event.EventType{event.EventDelete, event.EventInsert, event.EventUpdate} {
		for _, keepGone := range []bool{false, true} {
			var id, lsn uint64 = 0, 0x1000
			tail := newOLTail(t)
			tail.keepGone = keepGone
			olApply(t, tail, typ, 0, 2000, &id, &lsn)
			if b, floor := tail.Bytes(), int64(tail.Keys())*PGTailKeyBytesFloor; b < floor {
				t.Errorf("%v, keepGone %v: Bytes %d below %d keys at the floor, %d", typ, keepGone, b, tail.Keys(), floor)
			}
		}
	}
	var id, lsn uint64 = 0, 0x1000
	tail := newOLTail(t)
	tail.fold.pgTxn = nil
	olApply(t, tail, event.EventDelete, 0, 2000, &id, &lsn)
	tail.fold.pgTxn = nil
	if b, floor := tail.Bytes(), int64(tail.Keys())*PGTailKeyBytesFloor; b < floor {
		t.Errorf("no transaction records: Bytes %d below the floor %d", b, floor)
	}
}

// What a tail holds a key, a deleted one against an updated one, on the
// heap and as Bytes counts it, with the parts it is made of. A measure, not
// a check: run with PGTAIL_MEASURE=1 (PGTAIL_MEASURE_WHOLE=1 for the tail
// as it was, every change whole).
func TestPGTail_measureDeleteVsUpdate(t *testing.T) {
	if os.Getenv("PGTAIL_MEASURE") == "" {
		t.Skip("PGTAIL_MEASURE not set")
	}
	const keys = 200_000
	for _, typ := range []event.EventType{event.EventDelete, event.EventUpdate} {
		for round := range 2 {
			var id, lsn uint64 = 0, 0x1000
			before := pgHeapBytes()
			tail := newOLTail(t)
			tail.keepGone = os.Getenv("PGTAIL_MEASURE_WHOLE") != ""
			olApply(t, tail, typ, 0, keys, &id, &lsn)
			all := pgHeapBytes() - before
			est := tail.Bytes()
			n := tail.Keys()
			tail.dirty = nil
			noDirty := pgHeapBytes() - before
			tail.fold.pgTxn = nil
			noTxn := pgHeapBytes() - before
			tail.packed = nil
			noPacked := pgHeapBytes() - before
			t.Logf("%v round %d: %d keys (%d gone); heap %d B/key; Bytes() %d B/key; dirty marks %d, txn records %d, packed rows %d, the rest (changes, gone, keys) %d B/key; sizeof(ResultRow)=%d sizeof(pgGone)=%d",
				typ, round, n, len(tail.gone), all/keys, est/keys, (all-noDirty)/keys, (noDirty-noTxn)/keys, (noTxn-noPacked)/keys, noPacked/keys,
				unsafe.Sizeof(query.ResultRow{}), unsafe.Sizeof(pgGone{}))
			runtime.KeepAlive(tail)
		}
	}
}

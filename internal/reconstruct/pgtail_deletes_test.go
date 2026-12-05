package reconstruct

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"unsafe"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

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

// What a tail holds a key, a deleted one against an updated one: the
// measure, on the heap, with the dirty marks the next file clears, and
// without them. Run with PGTAIL_MEASURE=1.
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
			t.Logf("%v round %d: %d keys; heap %d B/key; Bytes() %d B/key; dirty marks %d, txn records %d, packed rows %d, the rest (changes map + ResultRow + key) %d B/key; sizeof(ResultRow)=%d",
				typ, round, n, all/keys, est/keys, (all-noDirty)/keys, (noDirty-noTxn)/keys, (noTxn-noPacked)/keys, noPacked/keys, unsafe.Sizeof(query.ResultRow{}))
			runtime.KeepAlive(tail)
		}
	}
}

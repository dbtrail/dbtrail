package parquetquery

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A MongoDB update keeps of the document before only what it changed: the archive
// gives it whole, as the index does. A table's row is given as it was stored, also
// one whose table has an _id.
func TestFetch_mongoUpdateBeforeIsWhole_3944(t *testing.T) {
	row := func(id, changed, before, after string) [2][]string {
		return [2][]string{
			{id, "Timestamp(1, 1)", "1", "1", "2026-02-19 14:00:00", "", "", "shop", "orders", "2", "1", changed, before, after, "0", "", ""},
			{"0", "0", "0", "0", "0", "1", "1", "0", "0", "0", "0", "0", "0", "0", "0", "1", "1"},
		}
	}
	dir := writeArchiveFixture(t, archive.BinlogEventColumns, [][2][]string{
		row("1", `["added","gone","v"]`, `{"gone":true,"v":1}`, `{"_id":1,"added":null,"same":"x","v":2}`),
		row("2", `["v"]`, `{"_id":1,"v":1}`, `{"_id":1,"v":2}`),
		row("3", `["v"]`, `{"v":1}`, `{"v":2,"same":"x"}`),
	})
	rows, err := Fetch(context.Background(), query.Options{Schema: "shop", Table: "orders", Limit: 10}, dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"_id":1,"gone":true,"same":"x","v":1}`, `{"_id":1,"v":1}`, `{"v":1}`}
	if len(rows) != len(want) {
		t.Fatalf("%d rows, want %d", len(rows), len(want))
	}
	for i, r := range rows {
		if got, _ := json.Marshal(r.RowBefore); string(got) != want[i] {
			t.Errorf("event %d before: %s, want %s", r.EventID, got, want[i])
		}
	}
}

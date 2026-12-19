package reconstruct

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// TestTail_unwritableValueIsARefusal_3690: a captured value the copy has no
// exact form for (a BIT number with no exact bytes, a damaged MariaDB UUID)
// is the same at every write, so the tail ends with a refusal the keeper
// logs once, not an error it retries at every statement while the table's
// tail stands still.
func TestTail_unwritableValueIsARefusal_3690(t *testing.T) {
	pk := []metadata.ColumnMeta{{Name: "id", IsPK: true, DataType: "int"}}
	for _, tc := range []struct {
		name, ddl string
		base      map[string]string
		value     any
		want      string
	}{
		{"bit with no exact bytes", "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `v` bit(8) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
			map[string]string{"id": "1", "v": "0x05"}, json.Number("5.5"), "has no exact bytes"},
		{"damaged MariaDB uuid", "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `v` uuid DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
			map[string]string{"id": "1", "v": "123e4567-e89b-12d3-a456-426655440000"}, "not-a-uuid", "has no correct uuid form"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			base := writeTailBase(t, dir, "t.parquet", tc.ddl, tc.base)
			tail, err := NewTail("shop", "t", tc.ddl, base, pk)
			if err != nil {
				t.Fatal(err)
			}
			img := map[string]any{"id": json.Number("1"), "v": tc.value}
			if err := tail.Apply([]query.ResultRow{{EventID: 1, BinlogFile: "binlog.000003", StartPos: 10, SchemaName: "shop", TableName: "t",
				EventType: event.EventUpdate, PKValues: "1", RowBefore: img, RowAfter: img}}); err != nil {
				t.Fatal(err)
			}
			_, err = tail.WriteFile(filepath.Join(dir, "t.tail.parquet"))
			var r *TailRefusal
			if !errors.As(err, &r) {
				t.Fatalf("got %v (%T), want a *TailRefusal", err, err)
			}
			if !strings.Contains(r.Reason, `shop.t column "v"`) || !strings.Contains(r.Reason, tc.want) {
				t.Errorf("reason %q does not name the column and say %q", r.Reason, tc.want)
			}
			// The scope: a refused table makes the whole refresh publish nothing.
			if !strings.Contains(r.Reason, "every baseline refresh of this server publishes nothing") {
				t.Errorf("reason %q does not say that every refresh of the server publishes nothing", r.Reason)
			}
			if n := strings.Count(r.Reason, `column "v"`); n != 1 {
				t.Errorf("reason %q names the column %d times, want once", r.Reason, n)
			}
			t.Logf("refusal: %s", r.Reason)
		})
	}
}

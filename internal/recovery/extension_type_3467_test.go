package recovery

import (
	"bytes"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3467 without a database: the refusal reads the resolvers the rendering
// reads (the newest one, and the one the row was captured under), and refuses
// before a byte reaches the writer. The other tables in the same window are
// not refused on their own.
func TestGenerateSQLFromRows_refusesExtensionTypedTable_3467(t *testing.T) {
	const reason = "extension type: column u is vsql_uuid.uuid"
	orders := &metadata.TableMeta{Schema: "shop", Table: "orders", Columns: []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true}}}
	items := &metadata.TableMeta{Schema: "shop", Table: "items", Columns: []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true}}}
	leftAs := func(id int) *metadata.Resolver {
		return metadata.NewResolverFromTablesAtExcluding(id, time.Time{}, map[string]*metadata.TableMeta{"shop.orders": orders}, map[string]string{"shop.items": reason})
	}
	cleanAs := func(id int) *metadata.Resolver {
		return metadata.NewResolverFromTables(id, map[string]*metadata.TableMeta{"shop.orders": orders, "shop.items": items})
	}

	itemRow := query.ResultRow{EventID: 1, SchemaName: "shop", TableName: "items", EventType: parser.EventDelete,
		SchemaVersion: 10, PKValues: "1", RowBefore: map[string]any{"id": 1}}
	orderRow := query.ResultRow{EventID: 2, SchemaName: "shop", TableName: "orders", EventType: parser.EventDelete,
		SchemaVersion: 10, PKValues: "7", RowBefore: map[string]any{"id": 7}}

	for _, tc := range []struct {
		name          string
		latest, atRow *metadata.Resolver
	}{
		// The rows were captured under snapshot 10; the newest is 20.
		{"left out in the newest snapshot", leftAs(20), cleanAs(10)},
		{"left out in the row's own snapshot", cleanAs(20), leftAs(10)},
	} {
		g := New(new(sql.DB), tc.latest)
		g.cache = map[uint32]*metadata.Resolver{10: tc.atRow}
		var buf bytes.Buffer
		n, err := g.GenerateSQLFromRows([]query.ResultRow{orderRow, itemRow}, &buf)
		if !errors.Is(err, metadata.ErrExtensionType) || !strings.Contains(err.Error(), "shop.items") || !strings.Contains(err.Error(), "vsql_uuid.uuid") {
			t.Errorf("%s: err = %v, want the extension-type refusal naming shop.items", tc.name, err)
		}
		if n != 0 || buf.Len() != 0 {
			t.Errorf("%s: wrote %d statement(s) before refusing:\n%s", tc.name, n, buf.String())
		}

		g = New(new(sql.DB), tc.latest)
		g.cache = map[uint32]*metadata.Resolver{10: tc.atRow}
		buf.Reset()
		if _, err := g.GenerateSQLFromRows([]query.ResultRow{orderRow}, &buf); err != nil || !strings.Contains(buf.String(), "`shop`.`orders`") {
			t.Errorf("%s: shop.orders alone must recover: %v\n%s", tc.name, err, buf.String())
		}
	}
}

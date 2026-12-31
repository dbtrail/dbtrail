package shim

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// colsServer is an engine that knows shop.orders by its newest snapshot,
// with columns now, and by the older ones, with ever too.
func colsServer(t *testing.T, now []string, ever ...string) *Handler {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	all := sqlmock.NewRows([]string{"column_name"})
	for _, n := range append(append([]string{}, now...), ever...) {
		all.AddRow(n)
	}
	mock.ExpectQuery("SELECT DISTINCT column_name FROM schema_snapshots").WithArgs("shop", "orders").WillReturnRows(all)
	tm := &metadata.TableMeta{Schema: "shop", Table: "orders", PKColumns: now[:1]}
	for i, n := range now {
		tm.Columns = append(tm.Columns, metadata.ColumnMeta{Name: n, OrdinalPosition: i + 1, IsPK: i == 0, DataType: "int", ColumnType: "int"})
	}
	return &Handler{indexDB: db, logger: slog.Default(), resolverFn: func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{"shop.orders": tm}), nil
	}}
}

// A listed column is found as written, in another case, or in an older
// snapshot, and one no snapshot has is refused (#3956).
func TestMatchColumns(t *testing.T) {
	for _, c := range []struct{ now, ask, want, unknown string }{
		{"id total", "id total", "id total", ""},
		{"id total", "ID Total", "id total", ""},
		{"id Total", "total", "Total", ""},
		{"id Total total", "TOTAL", "total", ""},
		{"id Total total", "Total", "Total", ""},
		{"id total", "Gone total", "gone total", ""}, // dropped since
		{"id total", "id nosuch", "", "nosuch"},
	} {
		t.Run(c.now+"/"+c.ask, func(t *testing.T) {
			h := colsServer(t, strings.Fields(c.now), "gone")
			q, err := h.MatchColumns(context.Background(), TimeTravelQuery{Schema: "shop", Table: "orders", PKColumn: "ID", Columns: strings.Fields(c.ask)})
			var unknown *UnknownColumnError
			if errors.As(err, &unknown) {
				if unknown.Column != c.unknown {
					t.Fatalf("refused %q, want %q", unknown.Column, c.unknown)
				}
				return
			}
			if err != nil || c.unknown != "" {
				t.Fatalf("err = %v, want %q refused", err, c.unknown)
			}
			if got := strings.Join(q.Columns, " "); got != c.want {
				t.Errorf("columns %q, want %q", got, c.want)
			}
			if q.PKColumn != "id" {
				t.Errorf("key %q, want id", q.PKColumn)
			}
			if got := strings.Join(q.labels, " "); got != c.ask {
				t.Errorf("labels %q, want them as written, %q", got, c.ask)
			}
		})
	}

	// A table in no snapshot: nothing to check the names against.
	h := colsServer(t, []string{"id"})
	q := TimeTravelQuery{Schema: "shop", Table: "other", Columns: []string{"x"}}
	if got, err := h.MatchColumns(context.Background(), q); err != nil || got.Columns[0] != "x" {
		t.Errorf("a table in no snapshot: %v, %v", got.Columns, err)
	}
}

// Older snapshots that cannot be read refuse the statement: the column may
// be there or not.
func TestMatchColumns_historyUnreadable(t *testing.T) {
	h := colsServer(t, []string{"id"})
	h.indexDB.Close()
	var unknown *UnknownColumnError
	_, err := h.MatchColumns(context.Background(), TimeTravelQuery{Schema: "shop", Table: "orders", Columns: []string{"x"}})
	if err == nil || errors.As(err, &unknown) {
		t.Fatalf("err = %v, want the read's own failure", err)
	}
}

// In a group a column one server has is enough, each server is asked under
// its own spelling, and one no server has is refused.
func TestGroupMatchColumns(t *testing.T) {
	members := func() []GroupMember {
		return []GroupMember{{Name: "east", Handler: colsServer(t, []string{"id", "total"})}, {Name: "west", Handler: colsServer(t, []string{"id", "Total", "note"})}}
	}
	q := TimeTravelQuery{Schema: "shop", Table: "orders", Columns: []string{"DBTRAIL_SERVER", "TOTAL", "Note"}}
	got, each, err := GroupMatchColumns(context.Background(), q, members())
	if err != nil {
		t.Fatal(err)
	}
	for what, c := range map[string][2]string{
		"the answer": {strings.Join(got.Columns, " "), "dbtrail_server total note"},
		"east":       {strings.Join(each[0].Columns, " "), "total Note"},
		"west":       {strings.Join(each[1].Columns, " "), "Total note"},
	} {
		if c[0] != c[1] {
			t.Errorf("%s: %q, want %q", what, c[0], c[1])
		}
	}
	image := GroupImage(map[string]any{"id": 1, "Total": "5"}, "west", got.Columns)
	if image["total"] != "5" || image["dbtrail_server"] != "west" {
		t.Errorf("west's row under the answer's names: %v", image)
	}
	q.Columns = []string{"id", "nosuch"}
	var unknown *UnknownColumnError
	if _, _, err := GroupMatchColumns(context.Background(), q, members()); !errors.As(err, &unknown) || unknown.Column != "nosuch" {
		t.Errorf("err = %v, want nosuch refused", err)
	}
}

// On the wire: MySQL's code for the unknown name, and the client's own
// spelling over the values of the column it means.
func TestTimeTravelColumns_mysql(t *testing.T) {
	const at = " AS OF '2026-05-23 18:20:13' WHERE ID = 1"
	h := groupServer(t, `{"id":1,"status":"new"}`)
	h.resolverCache = resolverCache{}
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	res, err := h.HandleQuery("SELECT STATUS, id FROM _flashback.orders" + at)
	if err != nil {
		t.Fatal(err)
	}
	if got := groupRows(t, res); got != "STATUS,id | new,1" {
		t.Errorf("got %s", got)
	}
	h = colsServer(t, []string{"id", "status"})
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	_, err = h.HandleQuery("SELECT nosuch FROM _flashback.orders" + at)
	var my *mysql.MyError
	if !errors.As(err, &my) || my.Code != mysql.ER_BAD_FIELD_ERROR || !strings.Contains(my.Message, "'nosuch'") {
		t.Errorf("err = %v, want 1054 naming nosuch", err)
	}
}

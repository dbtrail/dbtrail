package shim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// groupServer is one server's engine over a mocked index that holds one
// INSERT per row of images (id, then row_after), and knows shop.orders.
func groupServer(t *testing.T, rows ...string) *Handler {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mock.MatchExpectationsInOrder(false)
	for range 6 {
		mock.ExpectQuery("information_schema.PARTITIONS").
			WillReturnRows(sqlmock.NewRows([]string{"PARTITION_NAME", "PARTITION_DESCRIPTION"}))
		events := sqlmock.NewRows([]string{
			"event_id", "binlog_file", "start_pos", "end_pos", "event_timestamp",
			"gtid", "connection_id", "schema_name", "table_name", "event_type", "pk_values",
			"changed_columns", "row_before", "row_after", "schema_version", "query_text", "query_hash", "commit_ts_us"})
		for i, after := range rows {
			events.AddRow(i+1, "bin.1", 4, 5, time.Date(2026, 5, 1, 0, 0, i, 0, time.UTC),
				nil, nil, "shop", "orders", 1, fmt.Sprint(i+1), nil, nil, []byte(after), 1, nil, nil, nil)
		}
		mock.ExpectQuery("FROM binlog_events").WillReturnRows(events)
		mock.ExpectQuery("FROM schema_snapshots").WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_type"}))
		mock.ExpectQuery("schema_changes").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	}
	return &Handler{indexDB: db, cfg: Config{NoArchive: true, AllowGaps: true, IndexDBName: "idx"}, logger: slog.Default(),
		resolverFn: func() (*metadata.Resolver, error) {
			return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{
				"shop.orders": {Schema: "shop", Table: "orders", PKColumns: []string{"id"}, Columns: []metadata.ColumnMeta{
					{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "int", ColumnType: "int"},
					{Name: "status", OrdinalPosition: 2, DataType: "varchar", ColumnType: "varchar(20)"},
				}}}), nil
		}}
}

func groupHandler(t *testing.T, members ...GroupMember) *Handler {
	t.Helper()
	h := &Handler{cfg: Config{NoArchive: true}, logger: slog.Default()}
	h.BindActor("group:shards")
	h.BindTimeTravelGroup(func(context.Context) ([]GroupMember, error) { return members, nil })
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	return h
}

func groupRows(t *testing.T, res *mysql.Result) string {
	t.Helper()
	if res.Resultset == nil {
		return "none"
	}
	names := make([]string, len(res.Fields))
	for i, f := range res.Fields {
		names[i] = string(f.Name)
	}
	cells, err := textCells(res.Resultset, len(res.Fields))
	if err != nil {
		t.Fatal(err)
	}
	out := []string{strings.Join(names, ",")}
	for _, r := range cells {
		row := make([]string, len(r))
		for i, c := range r {
			row[i] = "NULL"
			if c != nil {
				row[i] = string(c)
			}
		}
		out = append(out, strings.Join(row, ","))
	}
	return strings.Join(out, " | ")
}

// One statement as of a moment reads every server of the group, each row
// under its server's name, and leaves one audit record that names them.
func TestGroupTimeTravel_readsEveryServer(t *testing.T) {
	rec := audittest.Install(t)
	const at = " AS OF '2026-05-23 18:20:13'"
	for _, c := range []struct{ stmt, want string }{
		{"SELECT * FROM _flashback.orders" + at, "dbtrail_server,id,status | east,1,new | east,2,paid | west,1,refunded"},
		{"SELECT * FROM _flashback.orders" + at + " WHERE id = 1", "dbtrail_server,id,status | east,1,new | west,1,refunded"},
		{"SELECT status, dbtrail_server FROM _flashback.orders" + at, "status,dbtrail_server | new,east | paid,east | refunded,west"},
		{"SELECT dbtrail_server FROM _flashback.orders" + at, "dbtrail_server | east | east | west"},
		{"SELECT * FROM _flashback.orders" + at + " LIMIT 2", "dbtrail_server,id,status | east,1,new | east,2,paid"},
	} {
		t.Run(c.stmt, func(t *testing.T) {
			east := []string{`{"id":1,"status":"new"}`, `{"id":2,"status":"paid"}`}
			if strings.Contains(c.stmt, "WHERE") {
				east = east[:1] // the mock does not filter
			}
			rec.Reset()
			h := groupHandler(t, GroupMember{Name: "east", Handler: groupServer(t, east...)},
				GroupMember{Name: "west", Handler: groupServer(t, `{"id":1,"status":"refunded"}`)})
			res, err := h.HandleQuery(c.stmt)
			if err != nil {
				t.Fatal(err)
			}
			got := groupRows(t, res)
			if got != c.want {
				t.Errorf("got  %s\nwant %s", got, c.want)
			}
			evs := rec.Events()
			if len(evs) != 1 {
				t.Fatalf("%d audit records, want one for the statement: %+v", len(evs), evs)
			}
			if d := evs[0].Detail; evs[0].Actor != "group:shards" || d["servers"] != "east,west" || d["rows"] != fmt.Sprint(strings.Count(c.want, " | ")) {
				t.Errorf("record = %s %v", evs[0].Actor, d)
			}
		})
	}
}

// A server that cannot answer refuses the statement, by name: rows left out
// would read like rows that were not there.
func TestGroupTimeTravel_everyServerOrNone(t *testing.T) {
	const stmt = "SELECT * FROM _flashback.orders AS OF '2026-05-23 18:20:13'"
	east := func() GroupMember {
		return GroupMember{Name: "east", Handler: groupServer(t, `{"id":1,"status":"new"}`)}
	}
	noTable := groupServer(t)
	noTable.resolverFn = func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{}), nil
	}
	own := groupServer(t, `{"id":1,"Dbtrail_Server":"x"}`)
	for name, c := range map[string]struct {
		west GroupMember
		code uint16
		want string
	}{
		"it hides columns":      {GroupMember{Name: "west", Handler: groupServer(t), Refusal: func() string { return "it hides some columns" }}, mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "server west: it hides some columns"},
		"it has no such table":  {GroupMember{Name: "west", Handler: noTable}, mysql.ER_PARSE_ERROR, "server west: table shop.orders is not in any indexed snapshot"},
		"a column of that name": {GroupMember{Name: "west", Handler: own}, mysql.ER_NOT_SUPPORTED_YET, "has a column called dbtrail_server"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := groupHandler(t, east(), c.west).HandleQuery(stmt)
			var my *mysql.MyError
			if !errors.As(err, &my) || my.Code != c.code || !strings.Contains(my.Message, c.want) {
				t.Errorf("err = %v, want %d with %q", err, c.code, c.want)
			}
		})
	}
	h := groupHandler(t)
	h.BindTimeTravelGroup(func(context.Context) ([]GroupMember, error) { return nil, errors.New("server west cannot be opened") })
	if _, err := h.HandleQuery(stmt); err == nil || !strings.Contains(err.Error(), "cannot be opened") {
		t.Errorf("a group that cannot be read: %v", err)
	}
}

// The cap on a whole table holds for the servers' rows together.
func TestGroupTimeTravel_rowCapIsTheGroups(t *testing.T) {
	h := groupHandler(t, GroupMember{Name: "east", Handler: groupServer(t, `{"id":1,"status":"new"}`, `{"id":2,"status":"new"}`)},
		GroupMember{Name: "west", Handler: groupServer(t, `{"id":1,"status":"new"}`)})
	h.cfg.FullTableRowCap = 2
	_, err := h.HandleQuery("SELECT * FROM _flashback.orders AS OF '2026-05-23 18:20:13'")
	var my *mysql.MyError
	if !errors.As(err, &my) || my.Code != mysql.ER_TOO_BIG_SELECT {
		t.Errorf("err = %v, want the cap's refusal", err)
	}
}

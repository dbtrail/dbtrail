package console

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

func groupRunIn(t *testing.T, f *sqlFixture, g ServerGroup, stmt, schema string, sess *sqlsandbox.Session) (sqlGroupOutcome, error) {
	t.Helper()
	return f.s.runSQLGroup(context.Background(), g, func(b *bundle) bool { return b != nil && !b.noArchive }, "t", stmt, schema, 100, sess)
}

// What a client asks before it writes a statement: a group lists its own
// tables once, with the column it adds, and not every server's beside them.
func TestSQLGroup_listsItsTables(t *testing.T) {
	f, g := groupFixture(t)
	for _, c := range []struct{ stmt, schema, want string }{
		{"SHOW TABLES", "shop", "[[orders]]"},
		{"SELECT table_schema, table_name FROM information_schema.tables", "", "[[shop orders]]"},
		{"SELECT table_name FROM duckdb_tables()", "", "[[orders]]"},
		// SHOW DATABASES as the MySQL port writes it.
		{`SELECT DISTINCT schema_name AS "Database" FROM information_schema.schemata WHERE schema_name = 'shop'`, "", "[[shop]]"},
		{"SELECT DISTINCT catalog_name FROM information_schema.schemata WHERE schema_name = 'shop'", "", "[[memory]]"},
		{"SELECT column_name FROM information_schema.columns WHERE table_name = 'orders' ORDER BY ordinal_position LIMIT 2", "", "[[dbtrail_server] [id]]"},
	} {
		out, err := groupRunIn(t, f, g, c.stmt, c.schema, nil)
		if err != nil {
			t.Errorf("%s: %v", c.stmt, err)
			continue
		}
		if got := fmt.Sprint(out.Result.Rows); got != c.want {
			t.Errorf("%s = %s, want %s", c.stmt, got, c.want)
		}
		if len(out.Read) != 0 {
			t.Errorf("%s: read = %+v, want none: it read no row", c.stmt, out.Read)
		}
	}
	out, err := groupRunIn(t, f, g, "SHOW ALL TABLES", "", nil)
	if err != nil || len(out.Result.Rows) != 1 || !strings.Contains(fmt.Sprint(out.Result.Rows), "dbtrail_server") {
		t.Errorf("SHOW ALL TABLES = %v %v", out.Result.Rows, err)
	}
}

// A table only some servers have is not listed, and naming it is refused:
// the list never offers what a statement cannot read.
func TestSQLGroup_doesNotListATableAServerLacks(t *testing.T) {
	f, g := groupFixture(t)
	west := f.s.cm.bundles[g.Members[1]]
	copyGuestTable(t, west.baselineSrc, "orders", "only_west")
	out, err := groupRunIn(t, f, g, "SHOW TABLES", "shop", nil)
	if err != nil || fmt.Sprint(out.Result.Rows) != "[[orders]]" {
		t.Errorf("SHOW TABLES = %v %v", out.Result.Rows, err)
	}
	_, err = groupRunIn(t, f, g, "SELECT count(*) FROM only_west", "shop", nil)
	if err == nil || !strings.Contains(err.Error(), "cannot be read whole") || !strings.Contains(err.Error(), "shop.only_west") {
		t.Errorf("a table one server lacks: %v", err)
	}
}

// With a schema set, a name of one part is the group's table, and a WITH that
// reads another WITH is still a WITH.
func TestSQLGroup_unqualifiedNames(t *testing.T) {
	f, g := groupFixture(t)
	for stmt, want := range map[string]string{
		"SELECT count(*) FROM orders": "[[4]]",
		"DESCRIBE orders":             "dbtrail_server",
		"WITH a AS (SELECT id FROM orders), b AS (SELECT * FROM a) SELECT count(*) FROM b":                     "[[4]]",
		"WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT count(*) FROM r": "[[3]]",
	} {
		out, err := groupRunIn(t, f, g, stmt, "shop", nil)
		if err != nil || !strings.Contains(fmt.Sprint(out.Result.Rows), want) {
			t.Errorf("%s = %v %v, want %s", stmt, out.Result.Rows, err, want)
		}
	}
}

// copyGuestTable adds a table to a server's snapshot: the file of from, under
// another name.
func copyGuestTable(t *testing.T, root, from, to string) {
	t.Helper()
	dir := filepath.Join(root, guestSnapshotDirName, "shop")
	data, err := os.ReadFile(filepath.Join(dir, from+".parquet"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, to+".parquet"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// The MySQL port's executor over a group: the group's rows, a note with every
// server and its snapshot, and what another connection does to the group
// governing the next statement.
func TestPortSQLGroup_run(t *testing.T) {
	f, g := groupFixture(t)
	tgt, ok := f.s.ResolveFlashbackGroup("SHARDS")
	if !ok || tgt.SQL == nil || tgt.Name != "shards" {
		t.Fatalf("group target = %+v %v", tgt, ok)
	}
	if _, ok := f.s.ResolveFlashbackGroup("west"); ok {
		t.Error("a server's name answered as a group")
	}
	ctx := context.Background()
	sess := sqlsandbox.Session{MySQLClock: true, MySQLText: true}
	res, err := tgt.SQL.Run(ctx, "SELECT dbtrail_server, count(*) FROM orders GROUP BY 1 ORDER BY 1", "shop", sess)
	if err != nil || fmt.Sprint(res.Rows) != "[[prod 2] [West 2]]" {
		t.Fatalf("rows = %v %v", res.Rows, err)
	}
	for _, want := range []string{"group shards", "prod (snapshot of ", "West (snapshot of ", "not one instant"} {
		if !strings.Contains(res.Note, want) {
			t.Errorf("note %q lacks %q", res.Note, want)
		}
	}
	if res, err = tgt.SQL.Run(ctx, "SELECT 1", "", sess); err != nil || res.Note != "" {
		t.Errorf("a statement that reads no table: note %q, err %v", res.Note, err)
	}
	// What the console refuses reaches the client as a reason of the copy's,
	// never as an unknown failure.
	var unavailable *sqlsandbox.UnavailableError
	if _, err = tgt.SQL.Run(ctx, "SELECT * FROM shop.nothere", "", sess); !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "cannot be read whole") {
		t.Errorf("a table no server has: %#v", err)
	}
	if err := f.s.cm.reg.DeleteGroup(g.Name); err != nil {
		t.Fatal(err)
	}
	if _, err = tgt.SQL.Run(ctx, "SELECT 1", "", sess); !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "was removed") {
		t.Errorf("after the group was removed: %#v", err)
	}
}

// Under a time zone other than UTC a DATETIME is read as the wall clock it
// is, and a TIMESTAMP moves with the zone, as on one server.
func TestPortSQLGroup_sessionTimeZone(t *testing.T) {
	f, _ := groupFixture(t)
	const ddl = "CREATE TABLE `visits` (\n  `id` int NOT NULL,\n  `d` datetime DEFAULT NULL,\n  `ts` timestamp NULL DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	row := [][]string{{"1", "2026-01-01 10:00:00", "2026-01-01 10:00:00"}}
	a := groupThirdServerTable(t, f, "NorthA", "visits", ddl, row)
	b := groupThirdServerTable(t, f, "NorthB", "visits", ddl, row)
	g, err := f.s.cm.reg.SetGroup("visits", []string{a, b})
	if err != nil {
		t.Fatal(err)
	}
	out, err := groupRunIn(t, f, g, "SELECT DISTINCT strftime(d, '%H:%M'), strftime(ts, '%H:%M') FROM shop.visits", "",
		&sqlsandbox.Session{TimeZone: "America/Bogota", MySQLClock: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(out.Result.Rows); got != "[[10:00 05:00]]" {
		t.Errorf("rows = %s, want the DATETIME as written and the TIMESTAMP in the zone", got)
	}
}

// The port takes a group's name as a username, so no login may take it.
func TestServerGroup_loginCannotTakeItsName(t *testing.T) {
	f, g := groupFixture(t)
	if _, err := f.s.cm.reg.SetPortLogin(g.Members[0], "Shards", "a-long-password-1"); !errors.Is(err, ErrPortLoginConflict) || !strings.Contains(err.Error(), "server group") {
		t.Errorf("application login: %v", err)
	}
	err := f.s.withRegistryLocked(func(entries []ServerEntry, groups []ServerGroup) error {
		return monitorLoginConflict(entries, groups, "shards")
	})
	if !errors.Is(err, ErrPortLoginConflict) {
		t.Errorf("monitor login: %v", err)
	}
}

// The MCP sql tool reads a group through its group argument, names the
// servers read, and records them.
func TestMCPSQLGroup(t *testing.T) {
	f, g := groupFixture(t)
	rec := audittest.Install(t)
	call := mcpSQLSession(t, f)
	isErr, text := call(map[string]any{"statement": "SELECT count(*) FROM shop.orders", "group": "shards"})
	if isErr {
		t.Fatal(text)
	}
	for _, want := range []string{`"rows":[[4]]`, `"group":"shards"`, `"servers":[{"id":"` + g.Members[0] + `","name":"prod","copy_updated_at":"`, `"name":"West"`} {
		if !strings.Contains(text, want) {
			t.Errorf("answer %s lacks %s", text, want)
		}
	}
	var recorded bool
	for _, ev := range rec.Events() {
		if ev.Action == "sql.run" && ev.Detail["group"] == "shards" && ev.Detail["servers"] == strings.Join(g.Members, ",") && ev.Detail["server"] == "" {
			recorded = true
		}
	}
	if !recorded {
		t.Errorf("no audit record of the group's statement: %+v", rec.Events())
	}
	for _, c := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"statement": "SELECT 1", "group": "nope"}, `unknown group "nope": use one of "shards"`},
		{map[string]any{"statement": "SELECT 1", "group": "shards", "server": "West"}, "not both"},
	} {
		if isErr, text := call(c.args); !isErr || !strings.Contains(text, c.want) {
			t.Errorf("%v = %v %s, want %q", c.args, isErr, text, c.want)
		}
	}
	// Access rules cannot filter free SQL, over a group as over a server.
	f.s.denyTables = []query.SchemaTable{{Schema: "shop", Table: "orders"}}
	if isErr, text := call(map[string]any{"statement": "SELECT 1", "group": "shards"}); !isErr || !strings.Contains(text, "access rules are active") {
		t.Errorf("under access rules: %v %s", isErr, text)
	}
}

// A token that may not read the server list gets no group's name, and no
// answer that would carry its servers' names.
func TestMCPSQLGroup_tokenWithoutTheServerList(t *testing.T) {
	f, _ := groupFixture(t)
	if got := f.s.mcpSQLGroups(&ext.AccessPolicy{}); got != nil {
		t.Errorf("groups offered to a token without servers:read: %+v", got)
	}
	if got := f.s.mcpSQLGroups(nil); got == nil || fmt.Sprint(got.Names) != "[shards]" {
		t.Errorf("groups for a full token = %+v", got)
	}
}

// The same holds for another server's table named with three parts (#3928).
func TestPortSQLGuests_sessionTimeZone(t *testing.T) {
	f, _ := groupFixture(t)
	groupThirdServerTable(t, f, "NorthA", "visits",
		"CREATE TABLE `visits` (\n  `id` int NOT NULL,\n  `d` datetime DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
		[][]string{{"1", "2026-01-01 10:00:00"}})
	q := portCopy(t, f)
	q.AllowOtherServers()
	res, err := q.Run(context.Background(), "SELECT strftime(d, '%H:%M') FROM norTHA.shop.visits", "",
		sqlsandbox.Session{TimeZone: "America/Bogota", MySQLClock: true})
	if err != nil || fmt.Sprint(res.Rows) != "[[10:00]]" {
		t.Errorf("rows = %v %v, want the DATETIME as stored", res.Rows, err)
	}
}

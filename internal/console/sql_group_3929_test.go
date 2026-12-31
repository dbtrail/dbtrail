package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// groupThirdServer adds a registry server "North" whose shop.orders is made
// from ddl and rows, and returns its id.
func groupThirdServer(t *testing.T, f *sqlFixture, ddl string, rows [][]string) string {
	t.Helper()
	return groupThirdServerTable(t, f, "North", "orders", ddl, rows)
}

// groupThirdServerTable is groupThirdServer for a server and a table of any
// name.
func groupThirdServerTable(t *testing.T, f *sqlFixture, name, table, ddl string, rows [][]string) string {
	t.Helper()
	north, err := f.s.cm.reg.Add(ServerEntry{Name: name, DSN: "u:p@tcp(h3:3306)/db"})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	path := filepath.Join(root, guestSnapshotDirName, "shop", table+".parquet")
	schemaFile := filepath.Join(t.TempDir(), "shop."+table+"-schema.sql")
	if err := os.WriteFile(schemaFile, []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	cols, err := baseline.ParseSchema(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{baseline.MetaKeyCreateTableSQL: ddl}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := w.WriteRow(r, make([]bool, len(r))); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.s.cm.bundles[north.ID] = &bundle{serverID: north.ID, baselineSrc: root, baselineConfigured: true}
	return north.ID
}

// groupFixture is guestSQLFixture with its two servers in one group.
func groupFixture(t *testing.T) (*sqlFixture, ServerGroup) {
	t.Helper()
	f, westID := guestSQLFixture(t, nil)
	// The fixture's selected server is the boot bundle under a registry id:
	// a group reaches its members by id, as it reaches any server.
	f.s.cm.bundles[f.s.cm.boot.serverID] = f.s.cm.boot
	g, err := f.s.cm.reg.SetGroup("shards", []string{f.s.cm.boot.serverID, westID})
	if err != nil {
		t.Fatal(err)
	}
	return f, g
}

func groupRun(t *testing.T, f *sqlFixture, g ServerGroup, stmt string) (sqlGroupOutcome, error) {
	t.Helper()
	return f.s.runSQLGroup(context.Background(), g, func(b *bundle) bool { return b != nil && !b.noArchive }, "t", stmt, "", 100, nil)
}

// A table read through a group is every member's rows, each with the server
// it came from.
func TestSQLGroup_unionWithTheServerOfEachRow(t *testing.T) {
	f, g := groupFixture(t)
	out, err := groupRun(t, f, g, "SELECT dbtrail_server, id, status FROM shop.orders ORDER BY 1, 2")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(out.Result.Rows); got != "[[prod 1 new] [prod 2 paid] [West 1 west-refunded] [West 7 west-only]]" {
		t.Errorf("rows = %s", got)
	}
	if len(out.Read) != 2 {
		t.Errorf("read = %+v, want both members", out.Read)
	}
	out, err = groupRun(t, f, g, "SELECT dbtrail_server, count(*) FROM shop.orders GROUP BY 1 ORDER BY 1")
	if err != nil || fmt.Sprint(out.Result.Rows) != "[[prod 2] [West 2]]" {
		t.Errorf("per server: %v %v", out.Result.Rows, err)
	}
}

func TestSQLGroup_refusals(t *testing.T) {
	f, g := groupFixture(t)
	for stmt, want := range map[string]string{
		"SELECT * FROM west.shop.orders": "has three parts",
		"SELECT * FROM events":           "each server's own",
		"SELECT * FROM shop.nothere":     "cannot be read whole",
	} {
		_, err := groupRun(t, f, g, stmt)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", stmt, err, want)
		}
	}
}

// A column that is a number in one server and text in another is refused by
// name, with each server's type: read together it would become text.
func TestSQLGroup_columnOfTwoKindsRefused(t *testing.T) {
	f, g := groupFixture(t)
	north := groupThirdServer(t, f, "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
		[][]string{{"9", "3"}})
	g, err := f.s.cm.reg.SetGroup("shards", append(g.Members, north))
	if err != nil {
		t.Fatal(err)
	}
	_, err = groupRun(t, f, g, "SELECT count(*) FROM shop.orders")
	if err == nil {
		t.Fatal("answered, want a refusal")
	}
	// A refusal of the statement, in the words written for it, not a failed
	// worker with DuckDB's error around them.
	var refusal *sqlRefusal
	if !errors.As(err, &refusal) || !strings.HasPrefix(refusal.Message, "column status of shop.orders") {
		t.Fatalf("error = %#v", err)
	}
	for _, want := range []string{"column status of shop.orders", "North: INTEGER", "West: VARCHAR", "would become text"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

// A wider type of the same kind, and a column one server lacks, are read:
// the wider type, and NULL for the server without the column.
func TestSQLGroup_widerTypeAndMissingColumn(t *testing.T) {
	f, g := groupFixture(t)
	north := groupThirdServer(t, f, "CREATE TABLE `orders` (\n  `id` bigint NOT NULL,\n  `note` varchar(8) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
		[][]string{{"9000000000", "n"}})
	g, err := f.s.cm.reg.SetGroup("shards", append(g.Members, north))
	if err != nil {
		t.Fatal(err)
	}
	out, err := groupRun(t, f, g, "SELECT dbtrail_server, id, status, note FROM shop.orders WHERE id > 5 ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(out.Result.Rows); got != "[[West 7 west-only <nil>] [North 9000000000 <nil> n]]" {
		t.Errorf("rows = %s", got)
	}
}

// A table that already has a column called dbtrail_server is refused.
func TestSQLGroup_tableWithTheServerColumnRefused(t *testing.T) {
	f, g := groupFixture(t)
	north := groupThirdServer(t, f, "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `dbtrail_server` varchar(8) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n",
		[][]string{{"9", "x"}})
	g, err := f.s.cm.reg.SetGroup("shards", append(g.Members, north))
	if err != nil {
		t.Fatal(err)
	}
	_, err = groupRun(t, f, g, "SELECT count(*) FROM shop.orders")
	var refusal *sqlRefusal
	if !errors.As(err, &refusal) || !strings.HasPrefix(refusal.Message, "table shop.orders has a column called dbtrail_server on server North") {
		t.Fatalf("error = %#v", err)
	}
}

// A member that cannot be read refuses the statement by name: no total that
// leaves a server out.
func TestSQLGroup_memberThatCannotBeReadRefuses(t *testing.T) {
	f, g := groupFixture(t)
	west := g.Members[1]
	f.s.cm.bundles[west] = &bundle{serverID: west, baselineSrc: f.root, baselineConfigured: true, noArchive: true}
	_, err := groupRun(t, f, g, "SELECT count(*) FROM shop.orders")
	if err == nil || !strings.Contains(err.Error(), `group "shards" cannot be read whole`) || !strings.Contains(err.Error(), "West") {
		t.Fatalf("error = %v", err)
	}
}

func groupReq(t *testing.T, s *Server, method, path, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, "http://127.0.0.1:8090"+path, strings.NewReader(body))
	req.Host = "127.0.0.1:8090"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	// The handlers behind their own patterns, without the token and the
	// permission table (authz has its own tests), as the fixture's other
	// tests call theirs.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/server-groups", s.handleServerGroupsList)
	mux.HandleFunc("PUT /api/server-groups/{name}", s.handleServerGroupPut)
	mux.HandleFunc("DELETE /api/server-groups/{name}", s.handleServerGroupDelete)
	mux.HandleFunc("POST /api/server-groups/{name}/sql", s.handleServerGroupSQL)
	mux.ServeHTTP(w, req)
	return w.Code, w.Body.String()
}

// The routes: make a group by server names, list it, run a statement over
// it, and forget it.
func TestServerGroupRoutes(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	f.s.cm.bundles[f.s.cm.boot.serverID] = f.s.cm.boot
	home, _ := f.s.cm.reg.Get(f.s.cm.boot.serverID)

	code, body := groupReq(t, f.s, "PUT", "/api/server-groups/shards", `{"members":["West",`+jsonString(home.Name)+`]}`)
	if code != http.StatusOK || !strings.Contains(body, westID) {
		t.Fatalf("PUT = %d %s", code, body)
	}
	code, body = groupReq(t, f.s, "GET", "/api/server-groups", "")
	if code != http.StatusOK || !strings.Contains(body, `"name":"shards"`) || !strings.Contains(body, `"name":"West"`) {
		t.Fatalf("GET = %d %s", code, body)
	}
	code, body = groupReq(t, f.s, "POST", "/api/server-groups/SHARDS/sql", `{"sql":"SELECT dbtrail_server, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1"}`)
	if code != http.StatusOK {
		t.Fatalf("POST sql = %d %s", code, body)
	}
	var resp sqlGroupResponse
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Group != "shards" || len(resp.Servers) != 2 || len(resp.Rows) != 2 || resp.CopyOldestAt == nil {
		t.Errorf("answer = %+v", resp)
	}
	for path, want := range map[string]int{
		"/api/server-groups/nothere/sql": http.StatusNotFound,
	} {
		if code, body := groupReq(t, f.s, "POST", path, `{"sql":"SELECT 1"}`); code != want {
			t.Errorf("%s = %d %s, want %d", path, code, body, want)
		}
	}
	for body, want := range map[string]string{
		`{"members":["West"]}`:          "at least 2",
		`{"members":["West","West"]}`:   "twice",
		`{"members":["West","nobody"]}`: "is not a server",
	} {
		if code, got := groupReq(t, f.s, "PUT", "/api/server-groups/other", body); code != http.StatusUnprocessableEntity || !strings.Contains(got, want) {
			t.Errorf("PUT %s = %d %s, want 422 with %q", body, code, got, want)
		}
	}
	// A group cannot take a server's name, nor a server a group's.
	if code, got := groupReq(t, f.s, "PUT", "/api/server-groups/west", `{"members":["West",`+jsonString(home.Name)+`]}`); code != http.StatusUnprocessableEntity || !strings.Contains(got, "is a server") {
		t.Errorf("group named as a server = %d %s", code, got)
	}
	if _, err := f.s.cm.reg.Add(ServerEntry{Name: "Shards", DSN: "u:p@tcp(h9:3306)/db"}); err == nil || !strings.Contains(err.Error(), "is a server group") {
		t.Errorf("server named as a group: %v", err)
	}
	if code, body := groupReq(t, f.s, "DELETE", "/api/server-groups/shards", ""); code != http.StatusNoContent {
		t.Fatalf("DELETE = %d %s", code, body)
	}
	if code, _ := groupReq(t, f.s, "DELETE", "/api/server-groups/shards", ""); code != http.StatusNotFound {
		t.Errorf("second DELETE = %d", code)
	}
}

// Removing a server takes it out of its groups, and a group left with one
// server goes with it: a group of one is that server.
func TestServerGroup_removedServerLeavesItsGroups(t *testing.T) {
	reg, err := LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, n := range []string{"a", "b", "c"} {
		e, err := reg.Add(ServerEntry{Name: n, DSN: "u:p@tcp(" + n + ":3306)/db"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.ID)
	}
	if _, err := reg.SetGroup("three", ids); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.SetGroup("two", ids[:2]); err != nil {
		t.Fatal(err)
	}
	if err := reg.Delete(ids[0]); err != nil {
		t.Fatal(err)
	}
	got := reg.Groups()
	if len(got) != 1 || got[0].Name != "three" || fmt.Sprint(got[0].Members) != fmt.Sprint(ids[1:]) {
		t.Errorf("groups after the removal = %+v", got)
	}
	// And it is what the file holds.
	again, err := LoadRegistry(reg.path)
	if err != nil {
		t.Fatal(err)
	}
	if g := again.Groups(); len(g) != 1 || g[0].Name != "three" {
		t.Errorf("groups read back = %+v", g)
	}
}

package console

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// guestSnapshotDirName is the guest's snapshot: another instant than the
// selected server's, as two servers copied separately have.
const guestSnapshotDirName = "2026-05-02T07-30-00Z"

// writeGuestBaseline writes shop.orders(id, status) for another server, with
// rows of its own: id 1 is in both servers with another status, id 7 only
// here.
func writeGuestBaseline(t *testing.T, dir string) {
	t.Helper()
	path := filepath.Join(dir, guestSnapshotDirName, "shop", "orders.parquet")
	schemaFile := filepath.Join(t.TempDir(), "shop.orders-schema.sql")
	ddl := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	if err := os.WriteFile(schemaFile, []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	cols, err := baseline.ParseSchema(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "west-refunded"}, {"7", "west-only"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// guestSQLFixture is the SQL fixture behind the real worker, selected as
// registry server "east", with a second registry server "west" that has a
// local copy of its own. westRules are west's hidden rules, nil for none.
func guestSQLFixture(t *testing.T, westRules *hiderules.Rules) (f *sqlFixture, westID string) {
	t.Helper()
	f, reg := hiddenSQLFixture(t, nil)
	west, err := reg.Add(ServerEntry{Name: "West", DSN: "u:p@tcp(h2:3306)/db"})
	if err != nil {
		t.Fatal(err)
	}
	if westRules != nil {
		reg.mu.Lock()
		for i := range reg.file.Servers {
			if reg.file.Servers[i].ID == west.ID {
				reg.file.Servers[i].Hidden = westRules
			}
		}
		reg.mu.Unlock()
	}
	root := t.TempDir()
	writeGuestBaseline(t, root)
	f.s.cm.bundles[west.ID] = &bundle{serverID: west.ID, baselineSrc: root, baselineConfigured: true}
	return f, west.ID
}

func guestAnswer(t *testing.T, f *sqlFixture, stmt string) (sqlResponse, int, string) {
	t.Helper()
	w := postSQL(t, f.s, `{"sql":`+jsonString(stmt)+`}`)
	var resp sqlResponse
	if w.Code == http.StatusOK {
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
	}
	return resp, w.Code, w.Body.String()
}

// One statement reads the selected server's table and another server's, each
// from its own copy, and the answer names the other server and its snapshot.
func TestSQLGuests_joinAcrossTwoServers(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	rec := installFakeSink(t)

	resp, code, body := guestAnswer(t, f,
		"SELECT e.id, e.status, w.status FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id ORDER BY 1")
	if code != http.StatusOK {
		t.Fatalf("join: %d %s", code, body)
	}
	if got := fmt.Sprint(resp.Rows); got != "[[1 new west-refunded]]" {
		t.Errorf("rows = %s, want the selected server's status beside west's", got)
	}
	if len(resp.OtherServers) != 1 || resp.OtherServers[0].ID != westID || resp.OtherServers[0].Name != "West" {
		t.Fatalf("other_servers = %+v, want west", resp.OtherServers)
	}
	if at := resp.OtherServers[0].CopyUpdatedAt; at == nil || at.Format("2006-01-02T15-04-05Z") != guestSnapshotDirName {
		t.Errorf("west's snapshot time = %v, want %s", at, guestSnapshotDirName)
	}
	if resp.CopyUpdatedAt == nil || !resp.CopyUpdatedAt.Equal(sqlSnapshotAt) {
		t.Errorf("copy_updated_at = %v, want the selected server's own %v", resp.CopyUpdatedAt, sqlSnapshotAt)
	}
	evs := rec.all()
	if len(evs) != 1 || evs[0].Detail["other_servers"] != westID {
		t.Errorf("audit = %+v, want one record naming west as another server read", evs)
	}

	// Both servers' rows in one result, each row saying where it came from.
	resp, code, body = guestAnswer(t, f,
		"SELECT 'east' AS server, id, status FROM shop.orders UNION ALL SELECT 'west', id, status FROM west.shop.orders ORDER BY 1, 2")
	if code != http.StatusOK {
		t.Fatalf("union: %d %s", code, body)
	}
	if got := fmt.Sprint(resp.Rows); got != "[[east 1 new] [east 2 paid] [west 1 west-refunded] [west 7 west-only]]" {
		t.Errorf("union rows = %s", got)
	}

	// By id, quoted (an id may start with a digit), and with no table of the
	// selected server at all.
	resp, code, body = guestAnswer(t, f, `SELECT count(*) FROM "`+westID+`".shop.orders`)
	if code != http.StatusOK || fmt.Sprint(resp.Rows) != "[[2]]" || len(resp.OtherServers) != 1 {
		t.Errorf("by id: %d %s (other_servers %+v), want 2 rows from west", code, body, resp.OtherServers)
	}
}

// A statement that names no other server is what it was: the selected
// server's rows, no other server in the answer, in the audit or in what the
// worker may read.
func TestSQLGuests_twoPartNamesStayTheSelectedServer(t *testing.T) {
	f, _ := guestSQLFixture(t, nil)
	rec := installFakeSink(t)
	resp, code, body := guestAnswer(t, f, "SELECT id, status FROM shop.orders ORDER BY 1")
	if code != http.StatusOK || fmt.Sprint(resp.Rows) != "[[1 new] [2 paid]]" {
		t.Fatalf("%d %s", code, body)
	}
	if len(resp.OtherServers) != 0 || strings.Contains(body, "other_servers") {
		t.Errorf("other_servers = %+v in %s, want none", resp.OtherServers, body)
	}
	if evs := rec.all(); len(evs) != 1 || evs[0].Detail["other_servers"] != "" {
		t.Errorf("audit = %+v, want no other server", evs)
	}
	// The other server's name in a string is not a reference to it.
	resp, code, body = guestAnswer(t, f, "SELECT id, 'west.shop.orders' AS note FROM shop.orders ORDER BY 1")
	if code != http.StatusOK || len(resp.OtherServers) != 0 || len(resp.Rows) != 2 {
		t.Errorf("a string naming west: %d %s, want the selected server alone", code, body)
	}
}

// What is hidden on the other server stays hidden when it is read as a
// guest: its view has no such column, a name that could bind elsewhere is
// refused, and its files cannot be read around the view.
func TestSQLGuests_hiddenRulesOfTheOtherServerHold(t *testing.T) {
	f, _ := guestSQLFixture(t, &hiderules.Rules{Columns: []string{"shop.orders.status"}})

	resp, code, body := guestAnswer(t, f, "SELECT * FROM west.shop.orders ORDER BY 1")
	if code != http.StatusOK || len(resp.Columns) != 1 || resp.Columns[0].Name != "id" || strings.Contains(body, "west-") {
		t.Fatalf("SELECT * FROM west: %d %s, want id alone", code, body)
	}
	// Unqualified status, with the selected server's orders (which has it)
	// in the same statement: it must not answer from there for west's rows.
	_, code, body = guestAnswer(t, f,
		"SELECT (SELECT status FROM west.shop.orders w WHERE w.id = e.id) FROM shop.orders e")
	if code == http.StatusOK || strings.Contains(body, "west-") {
		t.Errorf("an unqualified hidden name beside a table that has it: %d %s, want a refusal", code, body)
	}
	// The files, around the views: refused for the whole statement.
	_, code, body = guestAnswer(t, f,
		"SELECT count(*) FROM west.shop.orders, read_parquet('"+filepath.Join(f.root, sqlSnapshotDirName, "shop", "orders.parquet")+"')")
	if code == http.StatusOK {
		t.Errorf("a file reader in a statement that names a server with hidden rules: %d %s, want a refusal", code, body)
	}
}

// A server that cannot be read as a guest refuses the statement that names
// it, by name, and leaves every other statement alone.
func TestSQLGuests_refusals(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)

	_, code, body := guestAnswer(t, f, "SELECT * FROM west.shop.customers")
	if code == http.StatusOK || !strings.Contains(body, `West`) || !strings.Contains(body, "shop.customers") {
		t.Errorf("a table west does not have: %d %s", code, body)
	}
	_, code, body = guestAnswer(t, f, "SELECT * FROM west.orders")
	if code == http.StatusOK {
		t.Errorf("west.orders is the selected server's schema west, which does not exist: %d %s", code, body)
	}

	// Its copy only on S3.
	f.s.cm.bundles[westID].baselineSrc = "s3://bucket/west/"
	_, code, body = guestAnswer(t, f, "SELECT count(*) FROM west.shop.orders")
	if code == http.StatusOK || !strings.Contains(body, "West") || !strings.Contains(body, "S3") {
		t.Errorf("west only on S3: %d %s, want a refusal that names it", code, body)
	}
	resp, code, body := guestAnswer(t, f, "SELECT count(*) FROM shop.orders -- west.shop.orders is on S3")
	if code != http.StatusOK || fmt.Sprint(resp.Rows) != "[[2]]" {
		t.Errorf("a statement that only mentions west in a comment: %d %s, want the selected server's answer", code, body)
	}

	// Archive access off for it.
	f.s.cm.bundles[westID] = &bundle{serverID: westID, baselineSrc: f.root, baselineConfigured: true, noArchive: true}
	_, code, body = guestAnswer(t, f, "SELECT count(*) FROM west.shop.orders")
	if code == http.StatusOK || !strings.Contains(body, "West") {
		t.Errorf("west with archive access off: %d %s, want a refusal that names it", code, body)
	}
}

func TestSQLGuests_mentioned(t *testing.T) {
	for _, c := range []struct {
		stmt, alias string
		want        bool
	}{
		{"select * from west.shop.orders", "west", true},
		{`select * from "west".shop.orders`, "west", true},
		{`select * from "my server".shop.orders`, "my server", true},
		{"select * from shop.orders", "west", false},
		{"select west from shop.orders", "west", false},
	} {
		if got := sqlGuestMentioned(c.stmt, c.alias); got != c.want {
			t.Errorf("sqlGuestMentioned(%q, %q) = %v, want %v", c.stmt, c.alias, got, c.want)
		}
	}
}

// The page says which other servers an answer read, and how old each one's
// copy is; an answer from the selected server alone says nothing new.
func TestSQLPanel_otherServersNote(t *testing.T) {
	const harness = `
const f = (name) => vm.runInContext(name, ctx);
const arg = JSON.parse(process.argv[3]);
process.stdout.write(JSON.stringify(arg.map((r) => f("sqlResultNotes")(r, true, Date.parse("2026-05-02T08:00:00Z")))));
`
	raw := runSQLPanelHarness(t, harness, []map[string]any{
		{"rows": [][]any{{1}}, "other_servers": []map[string]any{{"id": "ab12", "name": "West", "copy_updated_at": "2026-05-02T07:30:00Z"}}},
		{"rows": [][]any{{1}}},
	})
	var out [][]string
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	want := "Also read from server West, from its copy updated 30 min ago. Each server is copied on its own, so this answer is not one instant."
	if len(out) != 2 || len(out[0]) != 1 || out[0][0] != want || len(out[1]) != 0 {
		t.Errorf("notes = %q, want [[%q] []]", out, want)
	}
}

// One statement names at most sqlMaxGuests other servers.
func TestSQLGuests_atMostFourOtherServers(t *testing.T) {
	uses := make([]sqlGuestUse, sqlMaxGuests+1)
	for i := range uses {
		uses[i].guest = &sqlGuest{id: fmt.Sprintf("s%d", i)}
	}
	_, refusal := sqlPlanGuests(uses, sqlMaxGuests, 1<<30, "2GB", sqlsandbox.Session{})
	if refusal == nil || !strings.Contains(refusal.Message, "at most 4") {
		t.Errorf("five other servers: %v, want a refusal that says the bound", refusal)
	}
}

// A server named like a database the worker's DuckDB already has is not
// reached by that name: memory.shop.orders stays the selected server's.
func TestSQLGuests_aServerNamedMemoryIsReachedByItsID(t *testing.T) {
	f, westID := guestSQLFixture(t, nil)
	// Set in the file directly: whether the registry would take the name is
	// not what this pins.
	reg := f.s.cm.reg
	reg.mu.Lock()
	for i := range reg.file.Servers {
		if reg.file.Servers[i].ID == westID {
			reg.file.Servers[i].Name = "memory"
		}
	}
	reg.mu.Unlock()
	resp, code, body := guestAnswer(t, f, "SELECT id FROM memory.shop.orders ORDER BY 1")
	if code != http.StatusOK || fmt.Sprint(resp.Rows) != "[[1] [2]]" || len(resp.OtherServers) != 0 {
		t.Errorf("memory.shop.orders: %d %s, want the selected server's rows", code, body)
	}
}

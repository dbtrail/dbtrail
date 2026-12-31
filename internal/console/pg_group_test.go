package console

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// What the PostgreSQL port's catalog says of a group's table holds for every
// server, and what they do not agree on is left unsaid.
func TestPGGroupTables(t *testing.T) {
	char5, varchar, integer, bigint, text := uint32(pgBpcharOID), uint32(1043), uint32(23), uint32(20), uint32(pgTextOID)
	table := func(name string, oid uint32, trimmed bool, cols ...baseline.PGColumn) CopyTable {
		ct := CopyTable{Schema: "public", Table: name, Relation: &baseline.PGRelation{OID: oid, Collations: true, PrimaryKey: []string{"id"}, Columns: cols}}
		if trimmed {
			ct.Trimmed = map[string]bool{"code": true}
		}
		return ct
	}
	id := baseline.PGColumn{Name: "id", TypeOID: integer, TypeMod: -1, NotNull: true, Default: "nextval('s')"}
	a := []CopyTable{
		table("orders", 100, true, id, baseline.PGColumn{Name: "code", TypeOID: char5, TypeMod: 9, NotNull: true},
			baseline.PGColumn{Name: "qty", TypeOID: integer, TypeMod: -1, NotNull: true}, baseline.PGColumn{Name: "extra", TypeOID: text, TypeMod: -1, NotNull: true}),
		table("only_a", 101, false, id),
	}
	b := []CopyTable{table("Orders", 200, false, id, baseline.PGColumn{Name: "code", TypeOID: char5, TypeMod: 14, NotNull: true},
		baseline.PGColumn{Name: "qty", TypeOID: bigint, TypeMod: -1}, baseline.PGColumn{Name: "secret", TypeOID: varchar, TypeMod: 8})}
	b[0].Hidden = []string{"secret"}
	got := pgGroupTables([][]CopyTable{a, b})
	if len(got) != 1 || got[0].Table != "orders" {
		t.Fatalf("tables = %+v, want the one both have", got)
	}
	r := got[0].Relation
	if r.OID != 100 || len(r.PrimaryKey) != 0 {
		t.Errorf("oid %d, key %v", r.OID, r.PrimaryKey)
	}
	want := []baseline.PGColumn{
		{Name: "dbtrail_server", TypeOID: text, TypeMod: -1, NotNull: true},
		{Name: "id", TypeOID: integer, TypeMod: -1, NotNull: true},
		{Name: "code", TypeOID: char5, TypeMod: -1, NotNull: true},
		{Name: "qty", TypeMod: -1},
		{Name: "extra", TypeOID: text, TypeMod: -1},
	}
	if len(r.Columns) != len(want) {
		t.Fatalf("columns = %+v", r.Columns)
	}
	for i := range want {
		if r.Columns[i] != want[i] {
			t.Errorf("column %d = %+v, want %+v", i, r.Columns[i], want[i])
		}
	}
	if got[0].Trimmed["code"] {
		t.Error("a char(n) one server's view does not trim is said to be trimmed")
	}
	b[0].Relation = nil
	if got := pgGroupTables([][]CopyTable{a, b}); got[0].Relation != nil {
		t.Error("a shape one server's snapshot does not record was said")
	}
}

func TestPGGroupNotCaptured(t *testing.T) {
	early, late := time.Unix(100, 0), time.Unix(200, 0)
	got := pgGroupNotCaptured([]string{"a", "b"}, [][]PGTableNotCaptured{
		{{Schema: "public", Table: "orders", Why: "no key", NoKey: true, SnapshotRead: late}},
		{{Schema: "public", Table: "orders", Why: "lost", SnapshotRead: early}, {Schema: "public", Table: "users", Why: "lost"}},
	})
	if len(got) != 2 || got[0].Why != "server a: no key; server b: lost" || got[0].NoKey || !got[0].SnapshotRead.Equal(early) || got[1].Why != "server b: lost" {
		t.Errorf("%+v", got)
	}
}

// The group's stamp changes with any server's snapshot, and a server that
// has no copy is named.
func TestSQLOnGroup_pgReads(t *testing.T) {
	f, g := groupFixture(t)
	q := &SQLOnGroup{s: f.s, name: g.Name}
	ctx := context.Background()
	names, err := q.PGCopyViewNames(ctx)
	if err != nil || len(names) != 1 || names[0] != [2]string{"shop", "orders"} {
		t.Fatalf("names = %v %v", names, err)
	}
	before, err := q.PGCopyStampFresh(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := f.s.cm.bundles[g.Members[1]]
	copyGuestTable(t, west.baselineSrc, "orders", "more")
	after, err := q.PGCopyStampFresh(ctx)
	if err != nil || after == before {
		t.Errorf("the stamp did not change with a server's snapshot (%v)", err)
	}
	if _, stamp, err := q.CopyTablesStamped(ctx); err != nil || stamp != after {
		t.Errorf("the tables' stamp is not the group's: %v", err)
	}
	west.baselineSrc = t.TempDir()
	_, err = q.PGCopyViewNames(ctx)
	if why := q.PGNoCopyYet(err); !strings.Contains(why, `"West"`) {
		t.Errorf("a server with no copy: %q (%v)", why, err)
	}
}

// A server further behind than its own limit refuses the group's statement
// on a port, by name; the SQL page and MCP, which have no limit for one
// server, have none for a group.
func TestSQLGroup_aServersOwnLimitHoldsOnAPort(t *testing.T) {
	f, g := groupFixture(t)
	reg := f.s.cm.reg
	reg.mu.Lock()
	for i := range reg.file.Servers {
		if reg.file.Servers[i].ID == g.Members[1] {
			reg.file.Servers[i].SQLMaxBehindSource = 60
		}
	}
	reg.mu.Unlock()
	const stmt = "SELECT count(*) FROM shop.orders"
	if _, err := groupRun(t, f, g, stmt); err != nil {
		t.Errorf("off the ports: %v", err)
	}
	_, err := f.s.runSQLGroup(withGroupOnPort(context.Background()), g, func(*bundle) bool { return true }, "t", stmt, "", 100, nil)
	var refusal *sqlRefusal
	if !errors.As(err, &refusal) || refusal.Status != http.StatusConflict || !strings.Contains(refusal.Message, "server ") || !strings.Contains(refusal.Message, "West") {
		t.Errorf("on a port: %v", err)
	}
}

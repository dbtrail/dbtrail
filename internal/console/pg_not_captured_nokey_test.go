package console

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/views"
)

// pgNoKeyFooter is the footer of a full read of a PostgreSQL table with the
// columns id and status, whose key is key (none when empty), its rows read
// at read. ordinals false: a snapshot written before the key was recorded.
func pgNoKeyFooter(t *testing.T, read time.Time, ordinals bool, key ...string) baseline.DumpMetadata {
	t.Helper()
	cols := []baseline.PGColumn{{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer"}, {Name: "status", TypeOID: 25, TypeMod: -1, Type: "text"}}
	if ordinals {
		for i := range cols {
			cols[i].Ordinal = i + 1
		}
	}
	enc, err := baseline.PGRelation{OID: 4242, Columns: cols, PrimaryKey: key}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return baseline.DumpMetadata{PGRelation: enc, LastDumpAt: read, LSN: 50}
}

// A table with no primary key is published by each update as its last full
// read left it (#3420), and nothing else holds it back in fast mode: the
// PostgreSQL port lists it beside the tables capture did not keep whole,
// once, with when that read was, and never a table that has a key.
func TestPGNotCapturedOf_noKey(t *testing.T) {
	read := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	now := read.Add(time.Hour)
	noState := func(views.BaselineTable) time.Time { return time.Time{} }
	healthy := &status.StreamStateInfo{Mode: "gtid", GapColumnsPresent: true}
	dropOf := func(table string) *status.StreamStateInfo {
		doc, err := json.Marshal(map[string]any{"replica_identity_not_full": map[string]any{
			"count": 1, "last_at": read.Add(time.Minute), "last_pos": 100, "tables": []string{table}}})
		if err != nil {
			t.Fatal(err)
		}
		return &status.StreamStateInfo{Mode: "gtid", GapColumnsPresent: true, CaptureSkips: sql.NullString{String: string(doc), Valid: true}}
	}
	keyed := pgNoKeyFooter(t, read, true, "id")
	noKey := pgNoKeyFooter(t, read, true)
	// cuts gives each table, by schema.table, the cut whose footer is md.
	cuts := func(by map[string]baseline.DumpMetadata) func(views.BaselineTable) pgCut {
		return func(tb views.BaselineTable) pgCut {
			md, ok := by[tb.Schema+"."+tb.Table]
			if !ok {
				return pgCut{refusal: "the snapshot file of x could not be read"}
			}
			return pgCut{md: md, footer: true, floor: md.LSN}
		}
	}
	shapeOf := func(seen uint64, key bool) metadata.PGRelationSchema {
		return metadata.PGRelationSchema{OID: 4242, SeenLSN: seen, Columns: []metadata.PGRelationColumn{{Name: "id", Ordinal: 1, IsPK: key}, {Name: "status", Ordinal: 2}}}
	}
	shapeNoKey := func(seen uint64) metadata.PGRelationSchema { return shapeOf(seen, false) }
	shapeKeyed := func(seen uint64) metadata.PGRelationSchema { return shapeOf(seen, true) }
	shapeAt := func(s metadata.PGRelationSchema, at time.Time) metadata.PGRelationSchema { s.SeenAt = at; return s }
	shapes := func(by map[string]metadata.PGRelationSchema) func(string, string) (metadata.PGRelationSchema, bool) {
		return func(schema, table string) (metadata.PGRelationSchema, bool) {
			s, ok := by[schema+"."+table]
			return s, ok
		}
	}
	type listed struct {
		name  string
		noKey bool
	}
	for _, tc := range []struct {
		name       string
		tables     []views.BaselineTable
		cutOf      func(views.BaselineTable) pgCut
		st         *status.StreamStateInfo
		unreadable string
		now        time.Time
		want       []listed
		shapeOf    func(schema, table string) (metadata.PGRelationSchema, bool)
	}{
		{"a table with no key, alone", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), healthy, "", now, []listed{{"public.events", true}}, nil},
		{"beside a table with a key: only the one with none", []views.BaselineTable{{Schema: "public", Table: "orders"}, {Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": keyed, "public.events": noKey}), healthy, "", now, []listed{{"public.events", true}}, nil},
		{"two with no key: both", []views.BaselineTable{{Schema: "public", Table: "events"}, {Schema: "public", Table: "log"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey, "public.log": noKey}), healthy, "", now, []listed{{"public.events", true}, {"public.log", true}}, nil},
		{"a name with capitals and spaces, in a schema that is not public", []views.BaselineTable{{Schema: "Sales Data", Table: "My Events"}},
			cuts(map[string]baseline.DumpMetadata{"Sales Data.My Events": noKey}), healthy, "", now, []listed{{"Sales Data.My Events", true}}, nil},
		{"a table with a key: not listed", []views.BaselineTable{{Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": keyed}), healthy, "", now, nil, nil},
		// The table gained a key and was read again: its new file records
		// the key, and it leaves the list.
		{"a key added and read again: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": pgNoKeyFooter(t, read.Add(time.Hour), true, "id")}), healthy, "", now, nil, nil},
		// The key dropped and the table read again: its new file records
		// none, and it is listed from then on.
		{"a key dropped and read again: listed", []views.BaselineTable{{Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": pgNoKeyFooter(t, read, true)}), healthy, "", now, []listed{{"public.orders", true}}, nil},
		// A snapshot written before the key was recorded says nothing of it:
		// not taken for a table with none.
		{"a snapshot that does not record keys: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": pgNoKeyFooter(t, read, false)}), healthy, "", now, nil, nil},
		{"a snapshot that records no shape: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": {LastDumpAt: read, LSN: 50}}), healthy, "", now, nil, nil},
		{"a footer that could not be read: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(nil), healthy, "", now, nil, nil},
		// One reason per table: a loss of capture says it first.
		{"no key and a drop of capture: once, for the drop", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), dropOf("public.events"), "", now, []listed{{"public.events", false}}, nil},
		{"no key and capture's state unreadable: once, for that", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), nil, "the capture's state could not be read", now, []listed{{"public.events", false}}, nil},
		{"no key and published over a known loss: once, for the loss", []views.BaselineTable{{Schema: "public", Table: "events"}},
			func(views.BaselineTable) pgCut {
				return pgCut{refusal: "the snapshot of x was published over a known loss of captured changes", gap: true, md: noKey, footer: true}
			}, healthy, "", now, []listed{{"public.events", false}}, nil},
		{"no key, capture has saved no state for long: once, for that", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), nil, "", now, []listed{{"public.events", false}}, nil},
		// Capture has saved no state yet, and the read is young: not a loss,
		// but the table still has no key.
		{"no key, capture has saved no state yet, a young read: listed for the key", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), nil, "", read.Add(10 * time.Second), []listed{{"public.events", true}}, nil},
		{"no key, a tail refused for another reason: listed for the key", []views.BaselineTable{{Schema: "public", Table: "events"}},
			func(views.BaselineTable) pgCut {
				return pgCut{refusal: "the snapshot of x does not record an LSN to continue from", md: noKey, footer: true}
			}, healthy, "", now, []listed{{"public.events", true}}, nil},
		// The newer of the footer and the index's newest shape decides, as
		// the index's shape decides an update. The key dropped after the
		// full read, a change captured since: its footer still records it.
		{"a key dropped after the full read, a newer shape with none: listed", []views.BaselineTable{{Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": keyed}), healthy, "", now, []listed{{"public.orders", true}},
			shapes(map[string]metadata.PGRelationSchema{"public.orders": shapeNoKey(100)})},
		// A key added and read again, after changes captured with none: the
		// index's newest shape is still the one with none, older than the
		// read.
		{"a key added and read again, an older shape with none: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": keyed}), healthy, "", now, nil,
			shapes(map[string]metadata.PGRelationSchema{"public.events": shapeNoKey(10)})},
		// A key added and a change captured under it: updates lay the
		// changes over it again, whatever its last full read found.
		{"a key added, a newer shape names it: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), healthy, "", now, nil,
			shapes(map[string]metadata.PGRelationSchema{"public.events": shapeKeyed(100)})},
		{"no key, an older shape with none: listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey}), healthy, "", now, []listed{{"public.events", true}},
			shapes(map[string]metadata.PGRelationSchema{"public.events": shapeNoKey(10)})},
		// A full read's LSN is a floor, which can be before what it read: a
		// shape past it but committed before the read (the source's clock) is
		// older than the read.
		{"a key added and read again, a shape with none past the floor but committed before the read: not listed", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": keyed}), healthy, "", now, nil,
			shapes(map[string]metadata.PGRelationSchema{"public.events": shapeAt(shapeNoKey(100), read.Add(-time.Second))})},
		{"a key dropped, a shape with none past the floor committed after the read: listed", []views.BaselineTable{{Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": keyed}), healthy, "", now, []listed{{"public.orders", true}},
			shapes(map[string]metadata.PGRelationSchema{"public.orders": shapeAt(shapeNoKey(100), read.Add(time.Second))})},
		{"a shape with no position is not newer than the footer", []views.BaselineTable{{Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.orders": keyed}), healthy, "", now, nil,
			shapes(map[string]metadata.PGRelationSchema{"public.orders": shapeNoKey(0)})},
		{"a footer that says nothing of keys: the shape says", []views.BaselineTable{{Schema: "public", Table: "events"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": pgNoKeyFooter(t, read, false)}), healthy, "", now, []listed{{"public.events", true}},
			shapes(map[string]metadata.PGRelationSchema{"public.events": shapeNoKey(0)})},
		{"the index holds no shape of it: the footer says", []views.BaselineTable{{Schema: "public", Table: "events"}, {Schema: "public", Table: "orders"}},
			cuts(map[string]baseline.DumpMetadata{"public.events": noKey, "public.orders": keyed}), healthy, "", now, []listed{{"public.events", true}},
			shapes(map[string]metadata.PGRelationSchema{})},
		// Asked by the table's own schema and name: another schema's table of
		// the same name is not it.
		{"the shape is asked by schema and name", []views.BaselineTable{{Schema: "Sales Data", Table: "My Events"}, {Schema: "public", Table: "My Events"}},
			cuts(map[string]baseline.DumpMetadata{"Sales Data.My Events": keyed, "public.My Events": keyed}), healthy, "", now, []listed{{"Sales Data.My Events", true}},
			shapes(map[string]metadata.PGRelationSchema{"Sales Data.My Events": shapeNoKey(100), "public.my events": shapeNoKey(100)})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := pgNotCapturedOf(tc.tables, tc.cutOf, tc.st, tc.unreadable, tc.now, noState, tc.shapeOf)
			var names []listed
			for _, l := range got {
				names = append(names, listed{l.Schema + "." + l.Table, l.NoKey})
				if l.Why == "" {
					t.Errorf("%s.%s is listed without a reason", l.Schema, l.Table)
				}
				if !l.NoKey {
					continue
				}
				name := l.Schema + "." + l.Table
				if want := name + " " + strings.TrimPrefix(reconstruct.PGNoKeyNotCovered, "it "); l.Why != want {
					t.Errorf("%s: why %q, want %q", name, l.Why, want)
				}
				if !l.SnapshotRead.IsZero() && !l.SnapshotRead.Equal(read) && !l.SnapshotRead.Equal(read.Add(time.Hour)) {
					t.Errorf("%s: read at %v, want its full read's time %v", name, l.SnapshotRead, read)
				}
			}
			if len(names) != len(tc.want) {
				t.Fatalf("listed %v, want %v", names, tc.want)
			}
			for i := range names {
				if names[i] != tc.want[i] {
					t.Fatalf("listed %v, want %v", names, tc.want)
				}
			}
		})
	}
}

// The reason a table with no key is listed for begins with its name, from
// the update's own words: the update's sentence starts with "it".
func TestPGNoKeyWhy(t *testing.T) {
	if !strings.HasPrefix(reconstruct.PGNoKeyNotCovered, "it has no primary key") {
		t.Fatalf("reconstruct.PGNoKeyNotCovered = %q: pgNoKeyWhy names the table in place of its first word", reconstruct.PGNoKeyNotCovered)
	}
	got := pgNoKeyWhy("Sales Data", "My Events")
	if !strings.HasPrefix(got, "Sales Data.My Events has no primary key, so ") {
		t.Errorf("pgNoKeyWhy: %q", got)
	}
	t.Logf("the reason, as the port is given it: %s", got)
}

// A file an update laid changes over holds rows newer than the full read it
// started from: a table listed for its key, dropped since, is given no time
// for it, where a full read's file is given that read's.
func TestPGNotCapturedOf_noKeyFolded(t *testing.T) {
	read := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	folded := pgNoKeyFooter(t, read, true, "id")
	folded.FoldGeneration = 2
	full := pgNoKeyFooter(t, read, true, "id")
	dropped := metadata.PGRelationSchema{OID: 4242, SeenLSN: 100, Columns: []metadata.PGRelationColumn{{Name: "id", Ordinal: 1}, {Name: "status", Ordinal: 2}}}
	tables := []views.BaselineTable{{Schema: "public", Table: "folded"}, {Schema: "public", Table: "paired"}, {Schema: "public", Table: "refused"}, {Schema: "public", Table: "full"}}
	cuts := map[string]pgCut{
		"public.folded": {md: folded, footer: true, floor: folded.LSN},
		// An update's table delta beside the full read: the cut starts at
		// the delta's own.
		"public.paired":  {md: full, footer: true, floor: full.LSN + 70},
		"public.refused": {md: full, footer: true, refusal: "the table delta beside the copy of x is not whole"},
		"public.full":    {md: full, footer: true, floor: full.LSN},
	}
	got := pgNotCapturedOf(tables, func(tb views.BaselineTable) pgCut { return cuts[tb.Schema+"."+tb.Table] },
		&status.StreamStateInfo{Mode: "gtid", GapColumnsPresent: true}, "", read.Add(time.Hour), func(views.BaselineTable) time.Time { return time.Time{} },
		func(string, string) (metadata.PGRelationSchema, bool) { return dropped, true })
	if len(got) != 4 {
		t.Fatalf("listed %+v, want all four for their key", got)
	}
	for _, l := range got[:3] {
		if !l.NoKey || !l.SnapshotRead.IsZero() {
			t.Errorf("%s: no key %v, read at %v; want listed for its key with no time", l.Table, l.NoKey, l.SnapshotRead)
		}
	}
	if !got[3].NoKey || !got[3].SnapshotRead.Equal(read) {
		t.Errorf("a full read's file alone: no key %v, read at %v; want %v", got[3].NoKey, got[3].SnapshotRead, read)
	}
}

// The index's newest shapes are read once per schema snapshot: asked again
// with no newer snapshot, the index is asked only for the newest one; a
// newer one reads them again. An index that cannot be read leaves the
// footer to say.
func TestPGKeyShapesMemo(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	maxID := func(id int64) {
		mock.ExpectQuery("SELECT COALESCE\\(MAX\\(snapshot_id\\), 0\\) FROM schema_snapshots").WillReturnRows(sqlmock.NewRows([]string{"m"}).AddRow(id))
	}
	// load expects LoadPGShapes: orders (snapshot 1, then 3 when key is "")
	// and events, with no key.
	load := func(ordersKey string) {
		heads := sqlmock.NewRows([]string{"snapshot_id", "min", "max", "schema_name", "table_name", "lsn", "at"}).
			AddRow(1, 10, 10, "public", "orders", 50, time.Now()).
			AddRow(2, 11, 11, "public", "events", 60, time.Now())
		ordersID := 1
		if ordersKey == "" {
			ordersID = 3
			heads.AddRow(3, 10, 10, "public", "orders", 90, time.Now())
		}
		mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillReturnRows(heads)
		cols := sqlmock.NewRows([]string{"snapshot_id", "column_name", "ordinal_position", "column_key", "pg_type_oid", "pg_type_mod", "is_generated", "is_identity_always"})
		for _, id := range []int{ordersID, 2} {
			key := ordersKey
			if id == 2 {
				key = ""
			}
			cols.AddRow(id, "id", 1, key, 23, -1, false, false)
		}
		mock.ExpectQuery("WHERE snapshot_id IN").WillReturnRows(cols)
	}
	var m pgKeyShapesMemo
	ctx := context.Background()
	check := func(what string, shapeOf func(string, string) (metadata.PGRelationSchema, bool), want map[string][2]bool) {
		t.Helper()
		if shapeOf == nil {
			t.Fatalf("%s: no answer", what)
		}
		for name, w := range want {
			schema, table, _ := strings.Cut(name, ".")
			s, ok := shapeOf(schema, table)
			keyed := ok && len(s.Columns) > 0 && s.Columns[0].IsPK
			if keyed != w[0] || ok != w[1] {
				t.Errorf("%s: %s keyed=%v found=%v, want %v %v", what, name, keyed, ok, w[0], w[1])
			}
		}
	}
	maxID(3)
	load("PRI")
	check("first", m.shapeOf(ctx, db), map[string][2]bool{"public.orders": {true, true}, "public.events": {false, true}, "public.other": {false, false}, "PUBLIC.orders": {false, false}})
	maxID(3)
	check("the same snapshot", m.shapeOf(ctx, db), map[string][2]bool{"public.orders": {true, true}})
	maxID(4)
	load("")
	check("a newer snapshot: the key dropped", m.shapeOf(ctx, db), map[string][2]bool{"public.orders": {false, true}})
	mock.ExpectQuery("SELECT COALESCE").WillReturnError(errors.New("index down"))
	if got := m.shapeOf(ctx, db); got != nil {
		t.Error("an index that cannot be read: an answer, want none")
	}
	maxID(5)
	mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillReturnError(errors.New("index down"))
	// Shapes that cannot be read: the ones read before answer.
	check("shapes that cannot be read", m.shapeOf(ctx, db), map[string][2]bool{"public.orders": {false, true}})
	maxID(0)
	if got := m.shapeOf(ctx, db); got != nil {
		t.Error("no schema snapshot: an answer, want none")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// While one statement reads an index's shapes, another uses the shapes read
// before (or none), and does not read them too.
func TestPGKeyShapesMemo_oneLoadAtATime(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := pgKeyShapesMemo{by: map[*sql.DB]*pgKeyShapes{db: {snapshotID: 1, loading: true,
		shapes: map[string]metadata.PGRelationSchema{pgShapeKey("public", "t"): {Columns: []metadata.PGRelationColumn{{Name: "id", IsPK: true}}}}}}}
	mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"m"}).AddRow(2))
	got := m.shapeOf(context.Background(), db)
	if got == nil {
		t.Fatal("no answer while a load runs, want the shapes read before")
	}
	if _, ok := got("public", "t"); !ok {
		t.Error("the shapes read before: public.t not found")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// A load of the shapes that fails is not tried again for the same schema
// snapshot within pgKeyShapesRetry: the shapes read before answer, without
// the index being asked for them, however many statements come.
func TestPGKeyShapesMemo_failedLoadNotRetriedAtOnce(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old := map[string]metadata.PGRelationSchema{pgShapeKey("public", "t"): {Columns: []metadata.PGRelationColumn{{Name: "id", IsPK: true}}}}
	m := pgKeyShapesMemo{by: map[*sql.DB]*pgKeyShapes{db: {snapshotID: 1, shapes: old}}}
	maxID := func() {
		mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"m"}).AddRow(2))
	}
	maxID()
	mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillReturnError(errors.New("index slow"))
	var failedAt time.Time
	for i := range 3 {
		if i > 0 {
			maxID()
		}
		got := m.shapeOf(context.Background(), db)
		// A load tried again would fail again and stamp its own time:
		// sqlmock reports a missing query, never a surplus one.
		if at := m.by[db].failedAt; i == 0 {
			failedAt = at
		} else if !at.Equal(failedAt) {
			t.Errorf("call %d: the load was tried again (failed at %v, first at %v)", i+1, at, failedAt)
		}
		if got == nil {
			t.Fatalf("call %d: no answer, want the shapes read before", i+1)
		}
		if s, ok := got("public", "t"); !ok || !s.Columns[0].IsPK {
			t.Errorf("call %d: public.t %v %v, want the shape read before", i+1, s, ok)
		}
	}
	// Only the first call tried the load: no second load was asked for.
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// A dot is a character of a PostgreSQL name: schema "a.b" with table c is not
// schema a with table "b.c".
func TestPGKeyShapesMemo_dottedNames(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"m"}).AddRow(1))
	mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillReturnRows(
		sqlmock.NewRows([]string{"snapshot_id", "min", "max", "schema_name", "table_name", "lsn", "at"}).
			AddRow(1, 10, 10, "a.b", "c", 50, time.Now()))
	mock.ExpectQuery("WHERE snapshot_id IN").WillReturnRows(
		sqlmock.NewRows([]string{"snapshot_id", "column_name", "ordinal_position", "column_key", "pg_type_oid", "pg_type_mod", "is_generated", "is_identity_always"}).
			AddRow(1, "id", 1, "", 23, -1, false, false))
	var m pgKeyShapesMemo
	got := m.shapeOf(context.Background(), db)
	if got == nil {
		t.Fatal("no answer")
	}
	if _, ok := got("a.b", "c"); !ok {
		t.Error(`schema "a.b", table c: not found`)
	}
	if _, ok := got("a", "b.c"); ok {
		t.Error(`schema a, table "b.c": found the shape of schema "a.b", table c`)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// A load cut short by the statement that ran it is not a failure of the
// index: the shapes read before answer it, and the next statement loads
// again instead of waiting out pgKeyShapesRetry.
func TestPGKeyShapesMemo_canceledLoadTriedAgain(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old := map[string]metadata.PGRelationSchema{pgShapeKey("public", "t"): {Columns: []metadata.PGRelationColumn{{Name: "id", IsPK: true}}}}
	m := pgKeyShapesMemo{by: map[*sql.DB]*pgKeyShapes{db: {snapshotID: 1, shapes: old}}}
	maxID := func() {
		mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"m"}).AddRow(2))
	}
	heads := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"snapshot_id", "min", "max", "schema_name", "table_name", "lsn", "at"}).
			AddRow(2, 10, 10, "public", "t", 50, time.Now())
	}
	// The first statement's time runs out while the shapes load.
	maxID()
	mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillDelayFor(time.Second).WillReturnRows(heads())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	got := m.shapeOf(ctx, db)
	cancel()
	if got == nil {
		t.Fatal("a load cut short: no answer, want the shapes read before")
	}
	if s, ok := got("public", "t"); !ok || !s.Columns[0].IsPK {
		t.Errorf("a load cut short: public.t %v %v, want the shape read before", s, ok)
	}
	if e := m.by[db]; e.failedID != 0 || !e.failedAt.IsZero() {
		t.Errorf("a load cut short noted as a failure (snapshot %d at %v)", e.failedID, e.failedAt)
	}
	// The next statement loads again, and gets the new shape (no key).
	maxID()
	mock.ExpectQuery("FROM schema_snapshots\\s+WHERE pg_type_oid IS NOT NULL").WillReturnRows(heads())
	mock.ExpectQuery("WHERE snapshot_id IN").WillReturnRows(
		sqlmock.NewRows([]string{"snapshot_id", "column_name", "ordinal_position", "column_key", "pg_type_oid", "pg_type_mod", "is_generated", "is_identity_always"}).
			AddRow(2, "id", 1, "", 23, -1, false, false))
	got = m.shapeOf(context.Background(), db)
	if s, ok := got("public", "t"); !ok || s.Columns[0].IsPK {
		t.Errorf("the next statement: public.t %v %v, want the new shape, with no key", s, ok)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

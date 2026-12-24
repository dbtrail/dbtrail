package reconstruct

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

const base3757 = "CREATE TABLE `items` (\n  `id` bigint NOT NULL,\n  `val` varchar(40) NOT NULL,\n  `n` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB AUTO_INCREMENT=51 DEFAULT CHARSET=utf8mb4"

func withKey3757(key string) string {
	return strings.Replace(base3757, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  "+key+"\n", 1)
}

func TestSameColumns_3757(t *testing.T) {
	for _, c := range []struct {
		name, def string
		ok        bool
	}{
		{"an index added", withKey3757("KEY `ix_n` (`n`)"), true},
		{"a default set", strings.Replace(base3757, "`n` int NOT NULL,", "`n` int NOT NULL DEFAULT '7',", 1), true},
		{"a foreign key", withKey3757("CONSTRAINT `fk` FOREIGN KEY (`id`) REFERENCES `orders` (`id`) ON DELETE CASCADE"), true},
		{"a column more", strings.Replace(base3757, "`n` int NOT NULL,", "`n` int NOT NULL,\n  `m` int DEFAULT NULL,", 1), false},
		{"a type changed", strings.Replace(base3757, "`n` int NOT NULL,", "`n` bigint NOT NULL,", 1), false},
		{"null-ness changed", strings.Replace(base3757, "`n` int NOT NULL,", "`n` int DEFAULT NULL,", 1), false},
		{"a collation named", strings.Replace(base3757, "`val` varchar(40) NOT NULL", "`val` varchar(40) COLLATE utf8mb4_bin NOT NULL", 1), false},
		{"columns in another order", strings.Replace(strings.Replace(base3757, "  `val` varchar(40) NOT NULL,\n", "", 1), "`n` int NOT NULL,", "`n` int NOT NULL,\n  `val` varchar(40) NOT NULL,", 1), false},
		{"another table", strings.Replace(base3757, "`items`", "`orders`", 1), false},
		{"the same table in other case", strings.Replace(base3757, "`items`", "`Items`", 1), true},
		{"a type spelled in capitals", strings.Replace(base3757, "`n` int NOT NULL,", "`n` INT NOT NULL,", 1), true},
		{"not a CREATE TABLE", "CREATE VIEW `items` AS SELECT 1", false},
	} {
		why := sameColumns(c.def, base3757, "items")
		if (why == "") != c.ok {
			t.Errorf("%s: %q, want ok=%v", c.name, why, c.ok)
		}
	}
}

func TestWithoutAutoIncrement_3757(t *testing.T) {
	a := withoutAutoIncrement(base3757)
	b := withoutAutoIncrement(strings.Replace(base3757, "AUTO_INCREMENT=51", "AUTO_INCREMENT=9000", 1))
	c := withoutAutoIncrement(strings.Replace(base3757, " AUTO_INCREMENT=51", "", 1))
	if a != b || a != c {
		t.Fatalf("a counter alone tells the texts apart:\n%s\n%s\n%s", a, b, c)
	}
}

// One recorded row of the table, as loadRecordedDefinitions reads it.
type defRow3757 struct {
	at       time.Time // when it ran; time.Unix(1, 0) when zero
	schema   string    // "shop" when empty
	id       int64
	pos      int64
	typ      string
	def      any // string or nil
	readPos  int64
	readFile string
}

var defCols3757 = []string{"id", "detected_at", "binlog_file", "binlog_pos", "schema_name", "table_name",
	"ddl_type", "ddl_query", "snapshot_id", "after", "before", "table_definition", "definition_read_file", "definition_read_pos"}

func mockRecorded3757(t *testing.T, captureAt, pick int64, rows ...defRow3757) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	r := sqlmock.NewRows(defCols3757)
	for _, d := range rows {
		file := d.readFile
		if file == "" && d.readPos > 0 {
			file = "binlog.000007"
		}
		var rf, rp driver.Value
		if file != "" {
			rf, rp = file, d.readPos
		}
		// By time every row is outside the window: they are placed by position.
		schema := d.schema
		if schema == "" {
			schema = "shop"
		}
		at := d.at
		if at.IsZero() {
			at = time.Unix(1, 0)
		}
		r.AddRow(d.id, at, "binlog.000007", d.pos, schema, "items", d.typ, "ALTER TABLE items ...", nil, false, true, d.def != nil, rf, rp)
	}
	mock.ExpectQuery("FROM schema_changes").WillReturnRows(r)
	if captureAt > 0 {
		mock.ExpectQuery("FROM stream_state").WillReturnRows(sqlmock.NewRows([]string{"flavor", "binlog_file", "binlog_position", "capture_skips"}).
			AddRow("mysql", "binlog.000007", captureAt, nil))
	}
	// The text is the one of the row asked for by id, and of no other.
	for _, d := range rows {
		if text, ok := d.def.(string); ok && d.id == pick {
			mock.ExpectQuery("SELECT table_definition FROM schema_changes WHERE id").WithArgs(pick).
				WillReturnRows(sqlmock.NewRows([]string{"table_definition"}).AddRow(text))
		}
	}
	return db, mock
}

func window3757() DDLWindow {
	return DDLWindow{
		Since: time.Unix(1000, 0), Until: time.Unix(2000, 0),
		Anchor: &query.BinlogPos{File: "binlog.000007", Pos: 100},
		Cut:    &query.BinlogPos{File: "binlog.000007", Pos: 1000},
	}
}

func TestRecordedDefinition_3757(t *testing.T) {
	ix := withKey3757("KEY `ix_n` (`n`)")
	ix2 := withKey3757("KEY `ix_m` (`n`,`id`)")
	ctx := context.Background()
	for _, c := range []struct {
		name      string
		captureAt int64
		rows      []defRow3757
		want      string // the text used
		why       string // part of the reason, "" when none
		floor     int64  // the file's definition floor, 0 for none
		fullRead  time.Time
		reads     bool  // the definition's text is read
		pick      int64 // the id of the row it is read from, 1 when 0
		err       bool
	}{
		{name: "nothing recorded"},
		{name: "used", captureAt: 900, reads: true, rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}}, want: ix + ";\n"},
		{name: "the newest of two", captureAt: 900, reads: true, pick: 2,
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}, {id: 2, pos: 500, typ: "ALTER TABLE", def: ix2, readPos: 520}}, want: ix2 + ";\n"},
		{name: "a statement read twice", captureAt: 900, reads: true, pick: 2,
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}, {id: 2, pos: 300, typ: "ALTER TABLE", def: ix2, readPos: 700}}, want: ix2 + ";\n"},
		{name: "before the anchor", rows: []defRow3757{{id: 1, pos: 90, typ: "ALTER TABLE", def: ix, readPos: 95}}},
		{name: "after the cut", rows: []defRow3757{{id: 1, pos: 1200, typ: "ALTER TABLE", def: ix, readPos: 1300}}},
		{name: "the newest is after the cut",
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 1250}, {id: 2, pos: 1200, typ: "ALTER TABLE", def: ix2, readPos: 1250}},
			why:  "another schema change of the table (ALTER TABLE"},
		{name: "no definition with the newest", rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}, {id: 2, pos: 500, typ: "RENAME TABLE"}},
			why: "capture recorded no definition"},
		{name: "another table took the name before the read",
			rows: []defRow3757{{id: 1, pos: 300, typ: "RENAME TABLE", def: ix, readPos: 1200}, {id: 2, pos: 1100, typ: "DROP TABLE"}},
			why:  "another schema change of the table (DROP TABLE"},
		{name: "left out once, found from the floor", captureAt: 900, reads: true, floor: 50,
			rows: []defRow3757{{id: 1, pos: 80, typ: "ALTER TABLE", def: ix, readPos: 320}}, want: ix + ";\n"},
		{name: "before the floor", floor: 300, rows: []defRow3757{{id: 1, pos: 250, typ: "ALTER TABLE", def: ix, readPos: 320}}},
		{name: "ran long before the last full read", fullRead: time.Unix(1, 0).Add(2 * time.Hour),
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}}},
		{name: "ran a little before the last full read, by the clocks", captureAt: 900, reads: true, fullRead: time.Unix(1, 0).Add(10 * time.Minute),
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}}, want: ix + ";\n"},
		{name: "a row from an old numbering between the statement and its read", captureAt: 900, reads: true, pick: 2, fullRead: time.Unix(90000, 0),
			rows: []defRow3757{{id: 1, pos: 310, typ: "DROP TABLE"}, {id: 2, at: time.Unix(95000, 0), pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}}, want: ix + ";\n"},
		{name: "another schema by case", rows: []defRow3757{{schema: "Shop", id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}},
			why: "was recorded for Shop.items"},
		{name: "capture has not saved the read's place", captureAt: 310, rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320}},
			why: "capture has not saved a position past"},
		{name: "read in another sequence", rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: ix, readPos: 320, readFile: "mysql-bin.000001"}},
			why: "not after the statement"},
		{name: "a later column change in the text", captureAt: 900, reads: true,
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: strings.Replace(base3757, "`n` int NOT NULL,", "`n` bigint NOT NULL,", 1), readPos: 320}},
			why:  "differs from the snapshot's"},
		{name: "the same text but the counter", captureAt: 900, reads: true,
			rows: []defRow3757{{id: 1, pos: 300, typ: "ALTER TABLE", def: strings.Replace(base3757, "AUTO_INCREMENT=51", "AUTO_INCREMENT=77", 1), readPos: 320}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			pick, from := int64(0), ""
			if c.reads {
				pick = max(c.pick, 1)
				for _, r := range c.rows {
					if r.id == pick {
						from = fmt.Sprintf("binlog.000007:%d", r.pos)
					}
				}
			}
			db, mock := mockRecorded3757(t, c.captureAt, pick, c.rows...)
			var floor *query.BinlogPos
			if c.floor > 0 {
				floor = &query.BinlogPos{File: "binlog.000007", Pos: uint64(c.floor)}
			}
			got, why, err := recordedDefinition(ctx, db, "shop", "items", base3757, window3757(), floor, c.fullRead)
			if got.Text != c.want || (c.why == "") != (why == "") || !strings.Contains(why, c.why) || err != nil {
				t.Fatalf("got %q, why %q, err %v; want %q, why containing %q", got.Text, why, err, c.want, c.why)
			}
			if c.want != "" && got.From != from {
				t.Fatalf("the floor to store with %q is %q, want %q", got.Text, got.From, from)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A run with no positional window, or an index from before #3757, records
// nothing and reads nothing it does not need.
func TestRecordedDefinition_nothingToDo_3757(t *testing.T) {
	ctx := context.Background()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w := window3757()
	w.Cut = nil
	if got, why, err := recordedDefinition(ctx, db, "shop", "items", base3757, w, nil, time.Time{}); got.Text != "" || why != "" || err != nil {
		t.Fatalf("no cut: %+v %q %v", got, why, err)
	}
	mock.ExpectQuery("FROM schema_changes").WillReturnError(&mysqldriver.MySQLError{Number: 1054})
	if got, why, err := recordedDefinition(ctx, db, "shop", "items", base3757, window3757(), nil, time.Time{}); got.Text != "" || why != "" || err != nil {
		t.Fatalf("no definition columns: %+v %q %v", got, why, err)
	}
	// A read that fails is an error, not one more reason.
	mock.ExpectQuery("FROM schema_changes").WillReturnError(errors.New("connection reset"))
	if _, why, err := recordedDefinition(ctx, db, "shop", "items", base3757, window3757(), nil, time.Time{}); err == nil || why != "" {
		t.Fatalf("a failed read: %q %v", why, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// The backup's schema file keeps what mydumper wrote around the statement,
// and the statement ends the way a restore reads it.
func TestSpliceDefinition_3757(t *testing.T) {
	file := "/*!40101 SET NAMES binary*/;\n/*!40014 SET FOREIGN_KEY_CHECKS=0*/;\n\n" + base3757 + ";\n"
	ix := withKey3757("KEY `ix_n` (`n`)")
	out, same, ok := spliceDefinition(file, ix, "items")
	if !ok || same {
		t.Fatalf("ok %v same %v", ok, same)
	}
	want := "/*!40101 SET NAMES binary*/;\n/*!40014 SET FOREIGN_KEY_CHECKS=0*/;\n\n" + ix + ";\n"
	if out != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out, want)
	}
	if _, same, ok := spliceDefinition(file, strings.Replace(base3757, "AUTO_INCREMENT=51", "AUTO_INCREMENT=99", 1), "items"); !ok || !same {
		t.Fatalf("the counter alone: ok %v same %v", ok, same)
	}
	// A footer this build wrote, with no preamble, the same way.
	if out, _, ok := spliceDefinition(base3757, ix, "items"); !ok || out != ix+";\n" {
		t.Fatalf("no preamble: %q", out)
	}
}

func TestSameColumns_enumLabelCase_3757(t *testing.T) {
	enum := strings.Replace(base3757, "`n` int NOT NULL,", "`n` enum('A','b') NOT NULL,", 1)
	if why := sameColumns(strings.Replace(enum, "'A'", "'a'", 1), enum, "items"); why == "" {
		t.Fatal("an ENUM label that changed case reads as the same column")
	}
	if why := sameColumns(strings.Replace(enum, "enum(", "ENUM(", 1), enum, "items"); why != "" {
		t.Fatalf("ENUM spelled in capitals: %s", why)
	}
}

// A file carries the floor it stores, else its source's, else the source's
// anchor; a dump has none and reads from its anchor.
func TestDefinitionFloor_3757(t *testing.T) {
	dump := baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 900}
	if p := definitionFloor(dump); p == nil || *p != (query.BinlogPos{File: "binlog.000003", Pos: 900}) {
		t.Fatalf("a dump: %+v", p)
	}
	folded := dump
	folded.DefinitionFrom = "binlog.000002:77"
	if p := definitionFloor(folded); p == nil || *p != (query.BinlogPos{File: "binlog.000002", Pos: 77}) {
		t.Fatalf("a fold: %+v", p)
	}
	if got := definitionFromFor(mergeInput{SourceBaseline: baselineMeta{Metadata: folded}}); got != "binlog.000002:77" {
		t.Fatalf("carried: %q", got)
	}
	if got := definitionFromFor(mergeInput{SourceBaseline: baselineMeta{Metadata: dump}}); got != "binlog.000003:900" {
		t.Fatalf("from a dump: %q", got)
	}
	if got := definitionFromFor(mergeInput{DefinitionFrom: "binlog.000004:5", SourceBaseline: baselineMeta{Metadata: folded}}); got != "binlog.000004:5" {
		t.Fatalf("stored: %q", got)
	}
	for _, bad := range []string{"", "binlog.000002", ":5", "binlog.000002:x", "binlog.000002:0"} {
		if _, ok := parseFilePos(bad); ok {
			t.Errorf("%q parsed", bad)
		}
	}
}

// A file written from a base and its chain carries the BASE's floor, not the
// last pair's place: the pair is past statements whose definition the base
// does not store yet.
func TestDefinitionFromFor_baseWithChainKeepsBaseFloor_3757(t *testing.T) {
	t0 := time.Unix(5000, 0)
	pair := &tableDelta{Meta: baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 5000, SnapshotTimestamp: t0}}
	dump := baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 900}
	_, anchor := fetchFloor(t0, dump, pair)
	if got := definitionFromFor(mergeInput{SourceBaseline: baselineMeta{Metadata: anchor}}); got != "binlog.000003:900" {
		t.Fatalf("over a dump and a pair: %q, want the dump's place", got)
	}
	stored := baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 2000, DefinitionFrom: "binlog.000003:1200"}
	_, anchor = fetchFloor(t0, stored, pair)
	if got := definitionFromFor(mergeInput{SourceBaseline: baselineMeta{Metadata: anchor}}); got != "binlog.000003:1200" {
		t.Fatalf("over a base that stored one and a pair: %q", got)
	}
	if anchor.BinlogPos != 5000 {
		t.Fatalf("the fetch no longer resumes from the pair: %d", anchor.BinlogPos)
	}
}

// Partition maintenance alone does not write the table again.
func TestSameDefinition_3757(t *testing.T) {
	parts := func(n string) string {
		return base3757 + "\n/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (" + n + ") ENGINE = InnoDB) */;\n"
	}
	if !sameDefinition(parts("100"), parts("200")) {
		t.Error("a partition's bound tells the definitions apart")
	}
	if !sameDefinition(base3757+";\n", strings.Replace(base3757, "AUTO_INCREMENT=51", "AUTO_INCREMENT=52", 1)+"\n PARTITION BY HASH (`id`)\nPARTITIONS 4;\n") {
		t.Error("MariaDB's bare PARTITION BY tells the definitions apart")
	}
	if sameDefinition(parts("100"), strings.Replace(parts("100"), "PRIMARY KEY (`id`)", "PRIMARY KEY (`id`),\n  KEY `ix_n` (`n`)", 1)) {
		t.Error("an index added to a partitioned table reads as the same definition")
	}
}

// A floor past the file's anchor, or in another sequence, is from a
// numbering that started over: the anchor is the floor.
func TestDefinitionFloor_notPastTheAnchor_3757(t *testing.T) {
	m := baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 900, DefinitionFrom: "binlog.000040:77"}
	if p := definitionFloor(m); p == nil || *p != (query.BinlogPos{File: "binlog.000003", Pos: 900}) {
		t.Fatalf("past the anchor: %+v", p)
	}
	m.DefinitionFrom = "mysql-bin.000001:77"
	if p := definitionFloor(m); p == nil || *p != (query.BinlogPos{File: "binlog.000003", Pos: 900}) {
		t.Fatalf("another sequence: %+v", p)
	}
}

package reconstruct

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// snapCol is one column as a MySQL schema snapshot records it.
func snapCol(name, dataType, columnType, nullable, charset string) metadata.ColumnMeta {
	return metadata.ColumnMeta{Name: name, DataType: dataType, ColumnType: columnType, IsNullable: nullable, CharacterSet: charset}
}

// TestAddedColumnFor_3520 decides, for each kind of added column, whether the
// update fills it in and with what (the value MySQL gives the rows that
// existed when the column was added), or keeps refusing as before.
func TestAddedColumnFor_3520(t *testing.T) {
	intCol := snapCol("c", "int", "int", "NO", "")
	for _, tc := range []struct {
		name     string
		def      string
		col      metadata.ColumnMeta
		wantFill any // nil = NULL
		wantLine string
		wantWhy  string // non-empty = refused, and the reason holds this
	}{
		// Filled with NULL.
		{name: "nullable, no default", def: "TINYINT NULL", col: snapCol("flag2", "tinyint", "tinyint", "YES", ""),
			wantFill: nil, wantLine: "`flag2` tinyint"},
		{name: "nullable by omission", def: "TINYINT", col: snapCol("flag2", "tinyint", "tinyint", "YES", ""),
			wantFill: nil, wantLine: "`flag2` tinyint"},
		{name: "explicit DEFAULT NULL", def: "INT DEFAULT NULL", col: snapCol("c", "int", "int", "YES", ""),
			wantFill: nil, wantLine: "`c` int"},
		{name: "nullable datetime", def: "DATETIME NULL", col: snapCol("d", "datetime", "datetime", "YES", ""),
			wantFill: nil, wantLine: "`d` datetime"},
		{name: "nullable enum", def: "ENUM('a','b') NULL", col: snapCol("e", "enum", "enum('a','b')", "YES", "utf8mb4"),
			wantFill: nil, wantLine: "`e` enum('a','b')"},
		{name: "nullable json", def: "JSON", col: snapCol("j", "json", "json", "YES", ""),
			wantFill: nil, wantLine: "`j` json"},
		{name: "nullable text", def: "TEXT NULL", col: snapCol("x", "text", "text", "YES", "utf8mb4"),
			wantFill: nil, wantLine: "`x` text"},
		{name: "nullable blob", def: "BLOB", col: snapCol("b", "blob", "blob", "YES", ""),
			wantFill: nil, wantLine: "`b` blob"},
		{name: "nullable decimal", def: "DECIMAL(10,2) NULL", col: snapCol("p", "decimal", "decimal(10,2)", "YES", ""),
			wantFill: nil, wantLine: "`p` decimal(10,2)"},
		{name: "integer alias folds", def: "INTEGER UNSIGNED", col: snapCol("u", "int", "int unsigned", "YES", ""),
			wantFill: nil, wantLine: "`u` int unsigned"},
		{name: "comment kept", def: "INT NULL COMMENT 'it''s new'", col: snapCol("c", "int", "int", "YES", ""),
			wantFill: nil, wantLine: "`c` int COMMENT 'it''s new'"},
		{name: "visible is no change", def: "INT VISIBLE", col: snapCol("c", "int", "int", "YES", ""),
			wantFill: nil, wantLine: "`c` int"},

		// Filled with the constant default, as it was at the ADD.
		{name: "not null with integer default", def: "INT NOT NULL DEFAULT 5", col: intCol,
			wantFill: "5", wantLine: "`c` int NOT NULL DEFAULT '5'"},
		{name: "integer default in quotes", def: "INT NOT NULL DEFAULT '7'", col: intCol,
			wantFill: "7", wantLine: "`c` int NOT NULL DEFAULT '7'"},
		{name: "negative default", def: "INT NOT NULL DEFAULT -3", col: intCol,
			wantFill: "-3", wantLine: "`c` int NOT NULL DEFAULT '-3'"},
		{name: "leading zeros and plus", def: "INT NOT NULL DEFAULT +007", col: intCol,
			wantFill: "7", wantLine: "`c` int NOT NULL DEFAULT '7'"},
		{name: "nullable with a default gets the default", def: "INT NULL DEFAULT 5", col: snapCol("c", "int", "int", "YES", ""),
			wantFill: "5", wantLine: "`c` int DEFAULT '5'"},
		{name: "unsigned bigint at its top", def: "BIGINT UNSIGNED NOT NULL DEFAULT 18446744073709551615",
			col:      snapCol("c", "bigint", "bigint unsigned", "NO", ""),
			wantFill: "18446744073709551615", wantLine: "`c` bigint unsigned NOT NULL DEFAULT '18446744073709551615'"},
		{name: "varchar default", def: "VARCHAR(10) NOT NULL DEFAULT 'new'", col: snapCol("s", "varchar", "varchar(10)", "NO", "utf8mb4"),
			wantFill: "new", wantLine: "`s` varchar(10) NOT NULL DEFAULT 'new'"},
		{name: "varchar default with a quote", def: "VARCHAR(10) NOT NULL DEFAULT 'it''s'", col: snapCol("s", "varchar", "varchar(10)", "NO", "utf8mb4"),
			wantFill: "it's", wantLine: "`s` varchar(10) NOT NULL DEFAULT 'it''s'"},
		{name: "varchar keeps trailing spaces", def: "VARCHAR(10) NULL DEFAULT 'a '", col: snapCol("s", "varchar", "varchar(10)", "YES", "latin1"),
			wantFill: "a ", wantLine: "`s` varchar(10) DEFAULT 'a '"},
		{name: "empty string default", def: "CHAR(3) NOT NULL DEFAULT ''", col: snapCol("s", "char", "char(3)", "NO", "utf8mb3"),
			wantFill: "", wantLine: "`s` char(3) NOT NULL DEFAULT ''"},

		// NOT NULL with no DEFAULT: MySQL gives existing rows the type's zero.
		{name: "not null int, no default", def: "INT NOT NULL", col: intCol,
			wantFill: "0", wantLine: "`c` int NOT NULL"},
		{name: "not null unsigned tinyint, no default", def: "TINYINT UNSIGNED NOT NULL", col: snapCol("c", "tinyint", "tinyint unsigned", "NO", ""),
			wantFill: "0", wantLine: "`c` tinyint unsigned NOT NULL"},
		{name: "not null varchar, no default", def: "VARCHAR(10) NOT NULL", col: snapCol("s", "varchar", "varchar(10)", "NO", "utf8mb4"),
			wantFill: "", wantLine: "`s` varchar(10) NOT NULL"},
		{name: "not null char, no default", def: "CHAR(2) NOT NULL", col: snapCol("s", "char", "char(2)", "NO", "utf8mb4"),
			wantFill: "", wantLine: "`s` char(2) NOT NULL"},

		// Refused: the value per row is not known, or not derived exactly here.
		{name: "not null datetime, no default", def: "DATETIME NOT NULL", col: snapCol("d", "datetime", "datetime", "NO", ""), wantWhy: "datetime"},
		{name: "date literal default", def: "DATE NOT NULL DEFAULT '2020-01-01'", col: snapCol("d", "date", "date", "NO", ""), wantWhy: "date"},
		{name: "timestamp", def: "TIMESTAMP NULL", col: snapCol("ts", "timestamp", "timestamp", "YES", ""), wantWhy: "TIMESTAMP"},
		{name: "current timestamp", def: "DATETIME DEFAULT CURRENT_TIMESTAMP", col: snapCol("d", "datetime", "datetime", "YES", ""), wantWhy: "DEFAULT"},
		{name: "expression default uuid", def: "CHAR(36) DEFAULT (uuid())", col: snapCol("u", "char", "char(36)", "YES", "utf8mb4"), wantWhy: "DEFAULT"},
		{name: "expression default now", def: "DATETIME DEFAULT (now())", col: snapCol("d", "datetime", "datetime", "YES", ""), wantWhy: "DEFAULT"},
		{name: "json expression default", def: "JSON DEFAULT ('{}')", col: snapCol("j", "json", "json", "YES", ""), wantWhy: "DEFAULT"},
		{name: "virtual generated", def: "INT AS (id * 2) VIRTUAL", col: snapCol("g", "int", "int", "YES", ""), wantWhy: "AS"},
		{name: "stored generated", def: "INT GENERATED ALWAYS AS (id) STORED", col: snapCol("g", "int", "int", "YES", ""), wantWhy: "GENERATED"},
		{name: "auto increment", def: "INT NOT NULL AUTO_INCREMENT", col: intCol, wantWhy: "AUTO_INCREMENT"},
		{name: "unique", def: "INT UNIQUE", col: snapCol("c", "int", "int", "YES", ""), wantWhy: "UNIQUE"},
		{name: "serial", def: "SERIAL", col: snapCol("c", "bigint", "bigint unsigned", "NO", ""), wantWhy: "SERIAL"},
		{name: "on update", def: "DATETIME NULL ON UPDATE CURRENT_TIMESTAMP", col: snapCol("d", "datetime", "datetime", "YES", ""), wantWhy: "ON"},
		{name: "not null enum, no default", def: "ENUM('a','b') NOT NULL", col: snapCol("e", "enum", "enum('a','b')", "NO", "utf8mb4"), wantWhy: "enum"},
		{name: "enum default", def: "ENUM('a','b') NOT NULL DEFAULT 'a'", col: snapCol("e", "enum", "enum('a','b')", "NO", "utf8mb4"), wantWhy: "enum"},
		{name: "not null json", def: "JSON NOT NULL", col: snapCol("j", "json", "json", "NO", ""), wantWhy: "json"},
		{name: "not null text", def: "TEXT NOT NULL", col: snapCol("x", "text", "text", "NO", "utf8mb4"), wantWhy: "text"},
		{name: "decimal default", def: "DECIMAL(10,2) NOT NULL DEFAULT 5", col: snapCol("p", "decimal", "decimal(10,2)", "NO", ""), wantWhy: "decimal"},
		{name: "double default", def: "DOUBLE NOT NULL DEFAULT 1", col: snapCol("f", "double", "double", "NO", ""), wantWhy: "double"},
		{name: "bit default", def: "BIT(1) NOT NULL DEFAULT b'1'", col: snapCol("b", "bit", "bit(1)", "NO", ""), wantWhy: "DEFAULT"},
		{name: "out of range for tinyint", def: "TINYINT NOT NULL DEFAULT 300", col: snapCol("c", "tinyint", "tinyint", "NO", ""), wantWhy: "range"},
		{name: "negative for unsigned", def: "INT UNSIGNED NOT NULL DEFAULT -1", col: snapCol("c", "int", "int unsigned", "NO", ""), wantWhy: "range"},
		{name: "decimal literal on int", def: "INT NOT NULL DEFAULT 1.5", col: intCol, wantWhy: "1.5"},
		{name: "hex literal on int", def: "INT NOT NULL DEFAULT 0x10", col: intCol, wantWhy: "0x10"},
		{name: "true on int", def: "INT NOT NULL DEFAULT TRUE", col: intCol, wantWhy: "DEFAULT"},
		{name: "string literal on int that is not a number", def: "INT NOT NULL DEFAULT 'x'", col: intCol, wantWhy: "'x'"},
		{name: "double quoted string", def: "VARCHAR(5) NOT NULL DEFAULT \"x\"", col: snapCol("s", "varchar", "varchar(5)", "NO", "utf8mb4"), wantWhy: "read"},
		{name: "charset introducer", def: "VARCHAR(5) NOT NULL DEFAULT _utf8mb4'x'", col: snapCol("s", "varchar", "varchar(5)", "NO", "utf8mb4"), wantWhy: "DEFAULT"},
		{name: "default longer than the column", def: "VARCHAR(2) NOT NULL DEFAULT 'abc'", col: snapCol("s", "varchar", "varchar(2)", "NO", "utf8mb4"), wantWhy: "longer"},
		{name: "non-ASCII default", def: "VARCHAR(9) NOT NULL DEFAULT 'año'", col: snapCol("s", "varchar", "varchar(9)", "NO", "utf8mb4"), wantWhy: "ASCII"},
		{name: "char default with trailing space", def: "CHAR(3) NOT NULL DEFAULT 'a '", col: snapCol("s", "char", "char(3)", "NO", "utf8mb4"), wantWhy: "space"},
		{name: "explicit character set", def: "VARCHAR(5) CHARACTER SET latin1 NULL", col: snapCol("s", "varchar", "varchar(5)", "YES", "latin1"), wantWhy: "CHARACTER"},
		{name: "explicit collation", def: "VARCHAR(5) COLLATE utf8mb4_bin NULL", col: snapCol("s", "varchar", "varchar(5)", "YES", "utf8mb4"), wantWhy: "COLLATE"},
		{name: "a charset whose text is not ASCII-compatible", def: "VARCHAR(5) NOT NULL DEFAULT 'x'", col: snapCol("s", "varchar", "varchar(5)", "NO", "utf16"), wantWhy: "utf16"},
		{name: "invisible", def: "INT INVISIBLE", col: snapCol("c", "int", "int", "YES", ""), wantWhy: "INVISIBLE"},
		{name: "zerofill", def: "INT ZEROFILL NULL", col: snapCol("c", "int", "int unsigned zerofill", "YES", ""), wantWhy: "ZEROFILL"},
		{name: "bool is spelled differently by the snapshot", def: "BOOL NULL", col: snapCol("c", "tinyint", "tinyint(1)", "YES", ""), wantWhy: "tinyint(1)"},
		{name: "snapshot has another type", def: "INT NULL", col: snapCol("c", "bigint", "bigint", "YES", ""), wantWhy: "bigint"},
		{name: "snapshot says not null", def: "INT NULL", col: snapCol("c", "int", "int", "NO", ""), wantWhy: "NULL"},
		{name: "snapshot has no column type", def: "INT NULL", col: snapCol("c", "int", "", "YES", ""), wantWhy: "type"},
		{name: "snapshot does not know nullability", def: "INT NULL", col: snapCol("c", "int", "int", "", ""), wantWhy: "NULL"},
		{name: "generated in the snapshot", def: "INT NULL", col: metadata.ColumnMeta{Name: "c", DataType: "int", ColumnType: "int", IsNullable: "YES", IsGenerated: true}, wantWhy: "generated"},
		{name: "part of the key in the snapshot", def: "INT NOT NULL", col: metadata.ColumnMeta{Name: "c", DataType: "int", ColumnType: "int", IsNullable: "NO", IsPK: true}, wantWhy: "key"},
		{name: "a name with a backtick", def: "INT NULL", col: snapCol("a`b", "int", "int", "YES", ""), wantWhy: "backtick"},
		{name: "not null and null", def: "INT NOT NULL NULL", col: intCol, wantWhy: "NULL"},
		{name: "two defaults", def: "INT NOT NULL DEFAULT 1 DEFAULT 2", col: intCol, wantWhy: "DEFAULT"},
		{name: "after must be last", def: "INT AFTER a NOT NULL", col: intCol, wantWhy: "AFTER"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, why := addedColumnFor(ddltext.AddedColumnDef{Name: tc.col.Name, Definition: tc.def}, tc.col)
			if tc.wantWhy != "" {
				if why == "" {
					t.Fatalf("filled (%#v, line %q), want refused for %q", got.Fill, got.Line, tc.wantWhy)
				}
				if !strings.Contains(why, tc.wantWhy) {
					t.Errorf("reason %q does not say %q", why, tc.wantWhy)
				}
				return
			}
			if why != "" {
				t.Fatalf("refused: %s", why)
			}
			if !reflect.DeepEqual(got.Fill, tc.wantFill) {
				t.Errorf("fill = %#v, want %#v", got.Fill, tc.wantFill)
			}
			if got.Line != tc.wantLine {
				t.Errorf("line = %q, want %q", got.Line, tc.wantLine)
			}
			if got.Name != tc.col.Name {
				t.Errorf("name = %q, want the snapshot's %q", got.Name, tc.col.Name)
			}
		})
	}
}

// TestAddedColumnPosition_3520: FIRST and AFTER are read from the statement.
func TestAddedColumnPosition_3520(t *testing.T) {
	c := snapCol("c", "int", "int", "YES", "")
	for _, tc := range []struct {
		def   string
		first bool
		after string
	}{
		{"INT", false, ""},
		{"INT FIRST", true, ""},
		{"INT AFTER note", false, "note"},
		{"INT AFTER `my col`", false, "my col"},
	} {
		got, why := addedColumnFor(ddltext.AddedColumnDef{Name: "c", Definition: tc.def}, c)
		if why != "" {
			t.Fatalf("%q refused: %s", tc.def, why)
		}
		if got.First != tc.first || got.After != tc.after {
			t.Errorf("%q: first=%v after=%q, want first=%v after=%q", tc.def, got.First, got.After, tc.first, tc.after)
		}
	}
}

const ordersCreate3520 = "/*!40101 SET NAMES binary*/;\n" +
	"CREATE TABLE `orders` (\n" +
	"  `id` int unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `note` varchar(64) NOT NULL,\n" +
	"  `amount` decimal(10,2) NOT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `k_note` (`note`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"

const noKeysCreate3520 = "CREATE TABLE `t` (\n" +
	"  `a` int DEFAULT NULL,\n" +
	"  `b` int DEFAULT NULL\n" +
	") ENGINE=InnoDB;\n"

// TestWithAddedColumnLines_3520: the new CREATE TABLE puts each added column
// where the statement put it, and stays one the copy can parse.
func TestWithAddedColumnLines_3520(t *testing.T) {
	col := func(name string, first bool, after string) addedColumn {
		return addedColumn{Name: name, Line: "`" + name + "` tinyint", First: first, After: after}
	}
	for _, tc := range []struct {
		name      string
		create    string
		cols      []addedColumn
		wantOrder []string
		wantWhy   string
	}{
		{"at the end, before the keys", ordersCreate3520, []addedColumn{col("flag2", false, "")},
			[]string{"id", "note", "amount", "flag2"}, ""},
		{"first", ordersCreate3520, []addedColumn{col("flag2", true, "")},
			[]string{"flag2", "id", "note", "amount"}, ""},
		{"after the first column", ordersCreate3520, []addedColumn{col("flag2", false, "id")},
			[]string{"id", "flag2", "note", "amount"}, ""},
		{"after the last column", ordersCreate3520, []addedColumn{col("flag2", false, "amount")},
			[]string{"id", "note", "amount", "flag2"}, ""},
		{"after a column named in another case", ordersCreate3520, []addedColumn{col("flag2", false, "NOTE")},
			[]string{"id", "note", "flag2", "amount"}, ""},
		{"after a column added just before", ordersCreate3520, []addedColumn{col("a1", false, "id"), col("a2", false, "a1")},
			[]string{"id", "a1", "a2", "note", "amount"}, ""},
		{"several, in statement order", ordersCreate3520, []addedColumn{col("a1", false, ""), col("a2", true, ""), col("a3", false, "")},
			[]string{"a2", "id", "note", "amount", "a1", "a3"}, ""},
		{"no keys, at the end", noKeysCreate3520, []addedColumn{col("c", false, "")},
			[]string{"a", "b", "c"}, ""},
		{"no keys, after the last", noKeysCreate3520, []addedColumn{col("c", false, "b")},
			[]string{"a", "b", "c"}, ""},
		{"no keys, first", noKeysCreate3520, []addedColumn{col("c", true, "")},
			[]string{"c", "a", "b"}, ""},
		{"after a column that is not there", ordersCreate3520, []addedColumn{col("flag2", false, "nope")}, nil, "nope"},
		{"not one column per line", "CREATE TABLE `t` (`a` int, `b` int) ENGINE=InnoDB;", []addedColumn{col("c", false, "")}, nil, "line"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, why := withAddedColumnLines(tc.create, tc.cols)
			if tc.wantWhy != "" {
				if why == "" || !strings.Contains(why, tc.wantWhy) {
					t.Fatalf("why = %q, want it to say %q (out %q)", why, tc.wantWhy, out)
				}
				return
			}
			if why != "" {
				t.Fatalf("refused: %s", why)
			}
			cols, err := baseline.ParseSchemaText(out)
			if err != nil {
				t.Fatalf("the new CREATE TABLE does not parse: %v\n%s", err, out)
			}
			var got []string
			for _, c := range cols {
				got = append(got, c.Name)
			}
			if !reflect.DeepEqual(got, tc.wantOrder) {
				t.Errorf("order = %q, want %q\n%s", got, tc.wantOrder, out)
			}
			// Every line in the body but the last ends with a comma.
			if strings.Contains(out, ",\n)") || strings.Contains(out, "int\n  `") || strings.Contains(out, "tinyint\n  ") {
				t.Errorf("commas are wrong:\n%s", out)
			}
			if !strings.HasPrefix(out, strings.SplitN(tc.create, "CREATE TABLE", 2)[0]) {
				t.Errorf("what came before CREATE TABLE changed:\n%s", out)
			}
		})
	}
}

// addRow3520 builds one recorded statement for placeWindowAdds. The window it is
// placed in: base at 10:00 anchored at binlog.000003:1000, target 10:05 cut at
// binlog.000003:5000.
func addRow3520(id uint64, pos uint64, at string, query string) windowDDL {
	ts, _ := time.Parse("15:04:05", at)
	since, _ := time.Parse("15:04:05", "10:00:00")
	until, _ := time.Parse("15:04:05", "10:05:00")
	return windowDDL{
		destructiveDDL: destructiveDDL{ID: id, Type: string(event.DDLAlterTable), DetectedAt: ts, File: "binlog.000003", Pos: pos,
			AfterSince: ts.After(since), AtOrBeforeUntil: !ts.After(until)},
		Schema: "shop", Table: "orders", Query: query,
	}
}

func window3520() DDLWindow {
	since, _ := time.Parse("15:04:05", "10:00:00")
	until, _ := time.Parse("15:04:05", "10:05:00")
	return DDLWindow{Since: since, Until: until,
		Anchor: &query.BinlogPos{File: "binlog.000003", Pos: 1000}, Cut: &query.BinlogPos{File: "binlog.000003", Pos: 5000}}
}

// TestPlaceWindowAdds_3520: the ADDs are filled in only when every statement
// the window may hold is one that only adds columns, and each ADD is proven
// inside it by position.
func TestPlaceWindowAdds_3520(t *testing.T) {
	add := "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL"
	for _, tc := range []struct {
		name     string
		rows     []windowDDL
		mutate   func(*DDLWindow)
		wantCols []string // the ADDs found, in binlog order
		wantWhy  string
	}{
		{"one ADD inside", []windowDDL{addRow3520(1, 2000, "10:01:00", add)}, nil, []string{"flag2"}, ""},
		{"before the window by position", []windowDDL{addRow3520(1, 900, "09:59:00", add)}, nil, nil, ""},
		{"after the window by time and position", []windowDDL{addRow3520(1, 6000, "10:06:00", add)}, nil, nil, ""},
		{"capture has not passed it: after the cut, inside by time",
			[]windowDDL{addRow3520(1, 6000, "10:04:00", add)}, nil, nil, "not passed"},
		{"at the anchor exactly is before", []windowDDL{addRow3520(1, 1000, "09:59:59", add)}, nil, nil, ""},
		{"at the cut exactly is inside", []windowDDL{addRow3520(1, 5000, "10:04:00", add)}, nil, []string{"flag2"}, ""},
		{"no position", []windowDDL{func() windowDDL { d := addRow3520(1, 0, "10:01:00", add); d.File = ""; return d }()}, nil, nil, "position"},
		{"two statements, binlog order", []windowDDL{
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders ADD COLUMN b INT NULL"),
			addRow3520(1, 2000, "10:01:00", "ALTER TABLE orders ADD COLUMN a INT NULL"),
		}, nil, []string{"a", "b"}, ""},
		{"the same row recorded twice by a replay", []windowDDL{addRow3520(1, 2000, "10:01:00", add), addRow3520(2, 2000, "10:01:00", add)},
			nil, []string{"flag2"}, ""},
		{"added twice", []windowDDL{addRow3520(1, 2000, "10:01:00", add), addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders ADD COLUMN FLAG2 INT NULL")},
			nil, nil, "more than once"},
		{"default changed later", []windowDDL{addRow3520(1, 2000, "10:01:00", "ALTER TABLE orders ADD COLUMN c INT NOT NULL DEFAULT 5"),
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders ALTER COLUMN c SET DEFAULT 7")}, nil, nil, "does more than add columns"},
		{"added and dropped", []windowDDL{addRow3520(1, 2000, "10:01:00", add),
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders DROP COLUMN flag2")}, nil, nil, "does more than add columns"},
		{"added then another column modified", []windowDDL{addRow3520(1, 2000, "10:01:00", add),
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders MODIFY note VARCHAR(80) NOT NULL")}, nil, nil, "does more than add columns"},
		{"added then renamed", []windowDDL{addRow3520(1, 2000, "10:01:00", add),
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders RENAME COLUMN note TO memo")}, nil, nil, "does more than add columns"},
		{"an index added in the window", []windowDDL{addRow3520(1, 2000, "10:01:00", add),
			addRow3520(2, 3000, "10:02:00", "ALTER TABLE orders ADD INDEX (flag2)")}, nil, nil, "does more than add columns"},
		{"another kind of statement", []windowDDL{func() windowDDL {
			d := addRow3520(1, 2000, "10:01:00", "CREATE TABLE orders (id int)")
			d.Type = string(event.DDLCreateTable)
			return d
		}()}, nil, nil, "CREATE TABLE"},
		{"a row with no schema", []windowDDL{func() windowDDL { d := addRow3520(1, 2000, "10:01:00", add); d.Schema = ""; return d }()},
			nil, nil, "told apart"},
		{"the text names another table", []windowDDL{addRow3520(1, 2000, "10:01:00", "ALTER TABLE other ADD COLUMN flag2 INT")},
			nil, nil, "names"},
		{"a text that may be cut", []windowDDL{addRow3520(1, 2000, "10:01:00", add+" COMMENT '"+strings.Repeat("x", maybeCutDDLBytes)+"'")},
			nil, nil, "cut short"},
		{"another numbering of the binlog", []windowDDL{func() windowDDL { d := addRow3520(1, 2000, "10:01:00", add); d.File = "mysql-bin.000003"; return d }()},
			nil, nil, "position"},
		{"no cut", []windowDDL{addRow3520(1, 2000, "10:01:00", add)}, func(w *DDLWindow) { w.Cut = nil }, nil, "position"},
		{"no anchor", []windowDDL{addRow3520(1, 2000, "10:01:00", add)}, func(w *DDLWindow) { w.Anchor = nil }, nil, "position"},
		{"a row at or below the mark that time does not place is before",
			[]windowDDL{addRow3520(7, 2000, "09:59:00", "ALTER TABLE orders MODIFY note VARCHAR(80)")},
			func(w *DDLWindow) { w.Mark = &DDLMark{ID: 7} }, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := window3520()
			if tc.mutate != nil {
				tc.mutate(&w)
			}
			adds, why := placeWindowAdds(tc.rows, w, "shop", "orders")
			if tc.wantWhy != "" {
				if why == "" || !strings.Contains(why, tc.wantWhy) {
					t.Fatalf("why = %q, want it to say %q", why, tc.wantWhy)
				}
				return
			}
			if why != "" {
				t.Fatalf("refused: %s", why)
			}
			var got []string
			for _, a := range adds {
				for _, d := range a.defs {
					got = append(got, d.Name)
				}
			}
			if !reflect.DeepEqual(got, tc.wantCols) {
				t.Errorf("columns = %q, want %q", got, tc.wantCols)
			}
		})
	}
}

// ordersSnapshot3520 is the schema snapshot after the ADD: flag2 at the end.
func ordersSnapshot3520(extra ...metadata.ColumnMeta) *metadata.TableMeta {
	cols := []metadata.ColumnMeta{
		{Name: "id", DataType: "int", ColumnType: "int unsigned", IsNullable: "NO", IsPK: true},
		{Name: "note", DataType: "varchar", ColumnType: "varchar(64)", IsNullable: "NO", CharacterSet: "utf8mb4"},
		{Name: "amount", DataType: "decimal", ColumnType: "decimal(10,2)", IsNullable: "NO"},
	}
	cols = append(cols, extra...)
	return &metadata.TableMeta{Schema: "shop", Table: "orders", Columns: cols, PKColumns: []string{"id"}}
}

func placedAdd(query string) []windowAdd {
	_, defs, ok := ddltext.AddedColumnDefs(query, "shop")
	if !ok {
		panic("unreadable: " + query)
	}
	return []windowAdd{{at: "2026-12-07T10:01:00Z (binlog.000003:2000)", defs: defs}}
}

// TestBuildAddedColumnsPlan_3520: the columns the window adds must be exactly
// the ones the snapshot has and the backup lacks, in the snapshot's order.
func TestBuildAddedColumnsPlan_3520(t *testing.T) {
	flag2 := metadata.ColumnMeta{Name: "flag2", DataType: "tinyint", ColumnType: "tinyint", IsNullable: "YES"}
	t.Run("one nullable column", func(t *testing.T) {
		p, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2),
			placedAdd("ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL"))
		if why != "" {
			t.Fatalf("refused: %s", why)
		}
		if !strings.Contains(p.CreateTableSQL, "  `flag2` tinyint,\n  PRIMARY KEY") {
			t.Errorf("CREATE TABLE:\n%s", p.CreateTableSQL)
		}
		if !p.has("flag2") || p.has("FLAG2") || p.has("note") {
			t.Errorf("has() is wrong")
		}
	})
	t.Run("a column the window adds that the snapshot lacks", func(t *testing.T) {
		_, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2),
			placedAdd("ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL, ADD COLUMN gone INT NULL"))
		if !strings.Contains(why, "gone") {
			t.Errorf("why = %q", why)
		}
	})
	t.Run("a column the snapshot has that no ADD in the window names", func(t *testing.T) {
		other := metadata.ColumnMeta{Name: "other", DataType: "int", ColumnType: "int", IsNullable: "YES"}
		_, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2, other),
			placedAdd("ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL"))
		if !strings.Contains(why, "other") {
			t.Errorf("why = %q", why)
		}
	})
	t.Run("added again although the backup has it", func(t *testing.T) {
		_, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2),
			placedAdd("ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL, ADD COLUMN Note INT NULL"))
		if !strings.Contains(why, "Note") {
			t.Errorf("why = %q", why)
		}
	})
	t.Run("position disagrees with the snapshot", func(t *testing.T) {
		_, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2),
			placedAdd("ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL FIRST"))
		if !strings.Contains(why, "order") {
			t.Errorf("why = %q", why)
		}
	})
	t.Run("name case follows the snapshot", func(t *testing.T) {
		p, why := buildAddedColumnsPlan(ordersCreate3520, ordersSnapshot3520(flag2),
			placedAdd("ALTER TABLE orders ADD COLUMN FLAG2 TINYINT NULL AFTER AMOUNT"))
		if why != "" {
			t.Fatalf("refused: %s", why)
		}
		if !strings.Contains(p.CreateTableSQL, "`flag2` tinyint") {
			t.Errorf("CREATE TABLE:\n%s", p.CreateTableSQL)
		}
	})
}

// TestAddedColumnsFill_3520: a row that has the column keeps its own value
// (a change after the ADD); a row without it (the backup's, or a change
// before the ADD) gets the value of the ADD.
func TestAddedColumnsFill_3520(t *testing.T) {
	p := &addedColumnsPlan{Columns: []addedColumn{{Name: "c", Fill: "5"}, {Name: "n", Fill: nil}}}
	p.index()
	before := map[string]any{"id": 1}
	got := p.fill(before)
	if !reflect.DeepEqual(got, map[string]any{"id": 1, "c": "5", "n": nil}) {
		t.Errorf("fill = %#v", got)
	}
	if len(before) != 1 {
		t.Errorf("the row handed in was changed: %#v", before)
	}
	after := map[string]any{"id": 2, "c": float64(9), "n": "x"}
	if got := p.fill(after); !reflect.DeepEqual(got, map[string]any{"id": 2, "c": float64(9), "n": "x"}) {
		t.Errorf("a row that has the columns = %#v", got)
	}
	nullAfter := map[string]any{"id": 3, "c": nil, "n": nil}
	if got := p.fill(nullAfter); got["c"] != nil {
		t.Errorf("a NULL the row carries became %#v", got["c"])
	}
	var none *addedColumnsPlan
	if got := none.fill(before); !reflect.DeepEqual(got, before) {
		t.Errorf("a nil plan changed the row")
	}
}

// The merge side: the backup holds orders (id, note, amount); the window adds
// c INT NOT NULL DEFAULT 5 after id, and changes rows before and after it.
const mergeBaseCreate3520 = "CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `note` varchar(64) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB;\n"

func writeBase3520(t *testing.T) string {
	t.Helper()
	cols, err := baseline.ParseSchemaText(mergeBaseCreate3520)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/orders.parquet"
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 10,
		Metadata: map[string]string{baseline.MetaKeyCreateTableSQL: mergeBaseCreate3520,
			baseline.MetaKeyBinlogFile: "binlog.000007", baseline.MetaKeyBinlogPos: "4"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "a"}, {"2", "b"}, {"3", "c"}, {"4", "d"}, {"5", "e"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestMergeFillsAddedColumns_3520 runs the real Parquet merge with a plan.
func TestMergeFillsAddedColumns_3520(t *testing.T) {
	src := writeBase3520(t)
	snapshot := &metadata.TableMeta{Schema: "mydb", Table: "orders", PKColumns: []string{"id"}, Columns: []metadata.ColumnMeta{
		{Name: "id", DataType: "int", ColumnType: "int", IsNullable: "NO", IsPK: true},
		{Name: "c", DataType: "int", ColumnType: "int", IsNullable: "NO"},
		{Name: "note", DataType: "varchar", ColumnType: "varchar(64)", IsNullable: "YES", CharacterSet: "utf8mb4"},
	}}
	plan, why := buildAddedColumnsPlan(mergeBaseCreate3520, snapshot,
		placedAdd("ALTER TABLE orders ADD COLUMN c INT NOT NULL DEFAULT 5 AFTER id"))
	if why != "" {
		t.Fatalf("refused: %s", why)
	}
	changes := map[string]*query.ResultRow{
		// Updated before the ADD: its image has no c.
		pkStrForInt(2): {PKValues: pkStrForInt(2), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(2), "note": "b-before"}},
		// Updated after the ADD: its image carries c.
		pkStrForInt(3): {PKValues: pkStrForInt(3), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(3), "c": float64(9), "note": "c-after"}},
		// Updated after the ADD to NULL is not possible (NOT NULL); 0 is a value.
		pkStrForInt(4): {PKValues: pkStrForInt(4), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(4), "c": float64(0), "note": "d-after"}},
		pkStrForInt(5): {PKValues: pkStrForInt(5), EventType: event.EventDelete},
		// Inserted before the ADD, and after it.
		pkStrForInt(6): {PKValues: pkStrForInt(6), EventType: event.EventInsert,
			RowAfter: map[string]any{"id": float64(6), "note": "f-before"}},
		pkStrForInt(7): {PKValues: pkStrForInt(7), EventType: event.EventInsert,
			RowAfter: map[string]any{"id": float64(7), "c": float64(11), "note": "g-after"}},
	}
	at := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	snapDir := t.TempDir() + "/" + SnapshotDirName(at)
	srcMeta, err := baseline.ReadParquetMetadata(src)
	if err != nil {
		t.Fatal(err)
	}
	rep := &TableReport{Schema: "mydb", Table: "orders"}
	err = mergeBaselineIntoParquet(context.Background(), mergeInput{
		LocalBaselinePath: src,
		CreateTableSQL:    plan.CreateTableSQL,
		Added:             plan,
		Schema:            "mydb",
		Table:             "orders",
		PKCols:            pkColsIntID(),
		Changes:           changes,
		ImageColumns:      map[string]struct{}{"id": {}, "note": {}, "c": {}},
		SawImage:          true,
		SnapshotDir:       snapDir,
		SnapshotAt:        at,
		Cut:               &query.BinlogPos{File: "binlog.000009", Pos: 4096},
		SourceBaseline:    baselineMeta{Path: src, Time: at.Add(-time.Hour), Metadata: srcMeta},
	}, rep)
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	out := snapDir + "/mydb/orders.parquet"
	got := map[int32]any{}
	for _, row := range readSnapshotRows(t, out) {
		got[row["id"].(int32)] = row["c"]
	}
	want := map[int32]any{1: int32(5), 2: int32(5), 3: int32(9), 4: int32(0), 6: int32(5), 7: int32(11)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("c by id = %v, want %v", got, want)
	}
	md, err := baseline.ReadParquetMetadata(out)
	if err != nil {
		t.Fatal(err)
	}
	if md.CreateTableSQL != plan.CreateTableSQL {
		t.Errorf("the published CREATE TABLE is not the new one:\n%s", md.CreateTableSQL)
	}
	cols, err := baseline.ParseSchemaText(md.CreateTableSQL)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, c := range cols {
		order = append(order, c.Name)
	}
	if !reflect.DeepEqual(order, []string{"id", "c", "note"}) {
		t.Errorf("published column order = %q", order)
	}
}

// TestMergeWithoutPlanStillRefusesAddedColumn_3520: the #602 guard is exempted
// for the planned columns only.
func TestMergeWithoutPlanStillRefusesAddedColumn_3520(t *testing.T) {
	src := writeBase3520(t)
	changes := map[string]*query.ResultRow{
		pkStrForInt(3): {PKValues: pkStrForInt(3), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(3), "c": float64(9), "d": float64(1), "note": "x"}},
	}
	plan := &addedColumnsPlan{Columns: []addedColumn{{Name: "c", Fill: "5"}}}
	plan.index()
	_, err := prepareMerge(context.Background(), mergeInput{LocalBaselinePath: src, CreateTableSQL: mergeBaseCreate3520,
		Schema: "mydb", Table: "orders", Changes: changes, Added: plan})
	if err == nil || !strings.Contains(err.Error(), "d") || strings.Contains(err.Error(), "column(s) c,") {
		t.Errorf("err = %v, want the #602 refusal naming d only", err)
	}
}

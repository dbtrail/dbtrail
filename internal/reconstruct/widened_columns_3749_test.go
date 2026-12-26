package reconstruct

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
)

const widen3749Create = "CREATE TABLE `t` (\n" +
	"  `id` int unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `n` smallint NOT NULL DEFAULT '2',\n" +
	"  `name` varchar(32) COLLATE utf8mb4_unicode_ci DEFAULT NULL COMMENT 'who, where',\n" +
	"  `code` varchar(8) CHARACTER SET latin1 NOT NULL,\n" +
	"  `z` int(5) unsigned zerofill DEFAULT NULL,\n" +
	"  `last` tinyint(1) DEFAULT NULL\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `ix` (`name`(10),`n`)\n" +
	") ENGINE=InnoDB AUTO_INCREMENT=9 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"

func column3749(t *testing.T, name string) baseline.Column {
	t.Helper()
	cols, err := baseline.ParseSchemaText(strings.Replace(widen3749Create, "DEFAULT NULL\n  PRIMARY", "DEFAULT NULL,\n  PRIMARY", 1))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cols {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no column %s", name)
	return baseline.Column{}
}

// The line a MODIFY leaves is the statement's, laid out as SHOW CREATE TABLE
// does; a statement that is not a widening, or says something the line
// cannot carry, is refused with the reason.
func TestWidenedColumnLine_3749(t *testing.T) {
	for _, tc := range []struct {
		col, def string
		line, to string
		why      string
	}{
		{"id", "BIGINT UNSIGNED NOT NULL AUTO_INCREMENT", "`id` bigint unsigned NOT NULL AUTO_INCREMENT", "bigint unsigned", ""},
		{"id", "bigint not null auto_increment", "`id` bigint NOT NULL AUTO_INCREMENT", "bigint", ""},
		{"id", "BIGINT UNSIGNED NOT NULL", "`id` bigint unsigned NOT NULL", "bigint unsigned", ""},
		{"n", "INT NOT NULL DEFAULT 2", "`n` int NOT NULL DEFAULT '2'", "int", ""},
		{"n", "INTEGER(11) NOT NULL DEFAULT -7 COMMENT 'it''s'", "`n` int NOT NULL DEFAULT '-7' COMMENT 'it''s'", "int", ""},
		{"n", "MEDIUMINT", "`n` mediumint DEFAULT NULL", "mediumint", ""},
		{"n", "SMALLINT NULL DEFAULT NULL", "`n` smallint DEFAULT NULL", "smallint", ""},
		{"n", "BIGINT NOT NULL", "`n` bigint NOT NULL", "bigint", ""},
		{"name", "VARCHAR(64)", "`name` varchar(64) DEFAULT NULL", "varchar(64)", ""},
		{"name", "varchar(32) NOT NULL DEFAULT 'it''s'", "", "", "NULL to NOT NULL"},
		{"name", "VARCHAR(255) DEFAULT 'it''s' COMMENT 'x'", "`name` varchar(255) DEFAULT 'it''s' COMMENT 'x'", "varchar(255)", ""},
		{"code", "VARCHAR(16) NOT NULL", "`code` varchar(16) NOT NULL", "varchar(16)", ""},
		{"code", "VARCHAR(16) NULL", "`code` varchar(16) DEFAULT NULL", "varchar(16)", ""},
		{"last", "SMALLINT", "`last` smallint DEFAULT NULL", "smallint", ""},

		{"id", "INT NOT NULL AUTO_INCREMENT", "", "", "int does not hold every value of int unsigned"},
		{"id", "BIGINT UNSIGNED NOT NULL AUTO_INCREMENT AUTO_INCREMENT", "", "", "AUTO_INCREMENT twice"},
		{"id", "BIGINT UNSIGNED NOT NULL DEFAULT 1 AUTO_INCREMENT", "", "", "AUTO_INCREMENT in a way"},
		{"n", "TINYINT NOT NULL", "", "", "tinyint does not hold every value of smallint"},
		{"n", "SMALLINT UNSIGNED NOT NULL", "", "", "smallint unsigned does not hold every value of smallint"},
		{"n", "INT UNSIGNED NOT NULL", "", "", "does not hold every value"},
		{"n", "INT NOT NULL DEFAULT 99999999999", "", "", "out of range for int"},
		{"n", "INT NOT NULL DEFAULT 'x'", "", "", "not a whole number"},
		{"n", "INT NOT NULL DEFAULT NULL", "", "", "NOT NULL with DEFAULT NULL"},
		{"n", "INT NOT NULL DEFAULT (1)", "", "", "an expression or a function"},
		{"n", "INT NOT NULL ZEROFILL", "", "", "ZEROFILL"},
		{"n", "INT ZEROFILL NOT NULL", "", "", "ZEROFILL"},
		{"n", "INT NOT NULL UNIQUE", "", "", "its definition says UNIQUE"},
		{"n", "INT NOT NULL INVISIBLE", "", "", "its definition says INVISIBLE"},
		{"n", "INT NOT NULL FIRST", "", "", "moves the column"},
		{"n", "INT NOT NULL AFTER id", "", "", "moves the column"},
		{"n", "DECIMAL(10,0) NOT NULL", "", "", "a change from smallint to decimal(10,0) is not one"},
		{"n", "BOOLEAN", "", "", "is not one"},
		{"n", "SERIAL", "", "", "SERIAL"},
		{"name", "VARCHAR(16)", "", "", "varchar(16) is shorter than varchar(32)"},
		{"name", "VARCHAR(64) NOT NULL", "", "", "NULL to NOT NULL"},
		{"name", "VARCHAR(64) CHARACTER SET utf8mb4", "", "", "its definition says CHARACTER"},
		{"name", "VARCHAR(64) COLLATE utf8mb4_bin", "", "", "its definition says COLLATE"},
		{"name", "VARCHAR(64) BINARY", "", "", "its definition says BINARY"},
		{"name", "VARCHAR(4) DEFAULT 'abcde'", "", "", "shorter"},
		{"name", "VARCHAR(40) DEFAULT 'ñ'", "", "", "not plain ASCII"},
		{"name", "VARCHAR(40) DEFAULT 5", "", "", "not a quoted string"},
		{"name", "VARCHAR(40) DEFAULT CURRENT_USER", "", "", "an expression or a function"},
		{"name", "CHAR(64)", "", "", "is not one"},
		{"name", "TEXT", "", "", "is not one"},
		{"name", "NATIONAL VARCHAR(64)", "", "", "its definition says VARCHAR"},
		{"z", "BIGINT UNSIGNED ZEROFILL", "", "", "ZEROFILL"},
		{"z", "BIGINT UNSIGNED", "", "", "it is a ZEROFILL column"},
		{"last", "TIMESTAMP", "", "", "TIMESTAMP"},
		{"last", "INT GENERATED ALWAYS AS (1)", "", "", "its definition says GENERATED"},
	} {
		line, to, why := widenedColumnLine(column3749(t, tc.col), ddltext.AddedColumnDef{Name: tc.col, Definition: tc.def})
		if tc.why != "" {
			if why == "" || !strings.Contains(why, tc.why) {
				t.Errorf("%s %s: why = %q (line %q), want it to say %q", tc.col, tc.def, why, line, tc.why)
			}
			continue
		}
		if why != "" || line != tc.line || to != tc.to {
			t.Errorf("%s %s: line %q to %q why %q, want line %q to %q", tc.col, tc.def, line, to, why, tc.line, tc.to)
		}
	}
}

// A default too long for the column is refused in its own words.
func TestWidenedColumnLineDefaultLength_3749(t *testing.T) {
	_, _, why := widenedColumnLine(column3749(t, "name"), ddltext.AddedColumnDef{Name: "name", Definition: "VARCHAR(33) DEFAULT '" + strings.Repeat("a", 34) + "'"})
	if !strings.Contains(why, "its DEFAULT is longer than varchar(33)") {
		t.Errorf("why = %q", why)
	}
}

// withColumnLines replaces a column's line and nothing else: the indent,
// the comma, every other line.
func TestWithColumnLines_3749(t *testing.T) {
	create := strings.Replace(widen3749Create, "DEFAULT NULL\n  PRIMARY", "DEFAULT NULL,\n  PRIMARY", 1)
	got, why := withColumnLines(create, map[string]string{"n": "`n` bigint NOT NULL", "last": "`last` smallint DEFAULT NULL"})
	if why != "" {
		t.Fatal(why)
	}
	want := strings.Replace(strings.Replace(create, "  `n` smallint NOT NULL DEFAULT '2',\n", "  `n` bigint NOT NULL,\n", 1),
		"  `last` tinyint(1) DEFAULT NULL,\n", "  `last` smallint DEFAULT NULL,\n", 1)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	// The last column line has no comma when no key follows it.
	bare := "CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB"
	got, why = withColumnLines(bare, map[string]string{"b": "`b` bigint DEFAULT NULL", "a": "`a` bigint NOT NULL"})
	if why != "" || got != "CREATE TABLE `t` (\n  `a` bigint NOT NULL,\n  `b` bigint DEFAULT NULL\n) ENGINE=InnoDB" {
		t.Errorf("got %q (%s)", got, why)
	}
	// A comment that ends in a comma is not the line's comma.
	commented := "CREATE TABLE `t` (\n  `a` int DEFAULT NULL COMMENT 'x,'\n) ENGINE=InnoDB"
	got, why = withColumnLines(commented, map[string]string{"a": "`a` bigint DEFAULT NULL"})
	if why != "" || got != "CREATE TABLE `t` (\n  `a` bigint DEFAULT NULL\n) ENGINE=InnoDB" {
		t.Errorf("got %q (%s)", got, why)
	}
	if _, why := withColumnLines(create, map[string]string{"nope": "`nope` int"}); why == "" {
		t.Error("a column with no line must be refused")
	}
	if _, why := withColumnLines("CREATE TABLE t (a int, b int)", map[string]string{"a": "`a` bigint"}); why == "" {
		t.Error("a CREATE TABLE on one line must be refused")
	}
}

// The statements the cut is carried forward for are the ones an update
// applies, and no other.
func TestColumnAlterAppliedByUpdate_3749(t *testing.T) {
	for q, want := range map[string]bool{
		"ALTER TABLE t ADD COLUMN a INT NULL":          true,
		"ALTER TABLE t DROP COLUMN a":                  true,
		"ALTER TABLE t RENAME COLUMN a TO b":           true,
		"ALTER TABLE t MODIFY a BIGINT":                true,
		"ALTER TABLE t CHANGE a b BIGINT":              false,
		"ALTER TABLE t CHANGE a a BIGINT":              true,
		"ALTER TABLE t ADD INDEX ix (a)":               false,
		"ALTER TABLE t MODIFY a BIGINT, DROP COLUMN b": false,
		"TRUNCATE TABLE t":                             false,
		"":                                             false,
	} {
		if got := columnAlterAppliedByUpdate(q, "shop"); got != want {
			t.Errorf("%q: %v, want %v", q, got, want)
		}
	}
}

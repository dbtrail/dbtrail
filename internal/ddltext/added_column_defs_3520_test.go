package ddltext

import (
	"testing"
)

// TestAddedColumnDefs: each added column comes with the text of its
// definition, as Normalize leaves it (#3520).
func TestAddedColumnDefs(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		want        []AddedColumnDef
	}{
		{"one column", "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL",
			[]AddedColumnDef{{"flag2", "TINYINT NULL"}}},
		{"spaces and comments collapse, strings stay as written",
			"ALTER TABLE t\n  ADD   c  VARCHAR(9)  /* x */ NOT NULL DEFAULT 'a  b'",
			[]AddedColumnDef{{"c", "VARCHAR(9) NOT NULL DEFAULT 'a  b'"}}},
		{"two columns, positions kept",
			"ALTER TABLE t ADD COLUMN a INT FIRST, ADD COLUMN `b c` INT AFTER a, ALGORITHM=INSTANT",
			[]AddedColumnDef{{"a", "INT FIRST"}, {"b c", "INT AFTER a"}}},
		{"a trailing semicolon is not part of the definition",
			"ALTER TABLE t ADD COLUMN c INT DEFAULT 5;",
			[]AddedColumnDef{{"c", "INT DEFAULT 5"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, defs, ok := AddedColumnDefs(tc.query, "shop")
			if !ok {
				t.Fatalf("not read: %q", tc.query)
			}
			if len(defs) != len(tc.want) {
				t.Fatalf("defs = %q, want %q", defs, tc.want)
			}
			for i := range defs {
				if defs[i] != tc.want[i] {
					t.Errorf("def %d = %q, want %q", i, defs[i], tc.want[i])
				}
			}
		})
	}
}

// TestAddedColumnDefs_sameStatementsAsAddedColumns: the two read exactly the
// same statements and name the same columns, so #1675 keeps its reading.
func TestAddedColumnDefs_sameStatementsAsAddedColumns(t *testing.T) {
	for _, q := range []string{
		"ALTER TABLE t ADD COLUMN c INT",
		"ALTER TABLE t ADD COLUMN c INT, ADD d VARCHAR(10) AFTER c",
		"ALTER TABLE t ADD COLUMN c INT, DROP COLUMN d",
		"ALTER TABLE t ADD INDEX (c)",
		"ALTER TABLE t ADD COLUMN c INT, ADD COLUMN C INT",
		"ALTER TABLE t ADD COLUMN c INT DEFAULT 'a\\'b'",
		"ALTER TABLE t ADD COLUMN c INT /*!80023 INVISIBLE */",
		"ALTER TABLE t ADD COLUMN c INT -- cut",
		"ALTER TABLE t ADD COLUMN c INT PRIMARY KEY",
		"ALTER TABLE t ALTER COLUMN c SET DEFAULT 7",
		"CREATE TABLE t (c INT)",
		"",
	} {
		tbl1, cols, ok1 := AddedColumns(q, "shop")
		tbl2, defs, ok2 := AddedColumnDefs(q, "shop")
		if ok1 != ok2 || tbl1 != tbl2 || len(cols) != len(defs) {
			t.Errorf("%q: AddedColumns = %v %v %q, AddedColumnDefs = %v %v %q", q, tbl1, ok1, cols, tbl2, ok2, defs)
			continue
		}
		for i := range cols {
			if cols[i] != defs[i].Name {
				t.Errorf("%q: column %d is %q and %q", q, i, cols[i], defs[i].Name)
			}
		}
	}
}

func TestAddedColumnPlace_3851(t *testing.T) {
	for _, c := range []struct {
		def   string
		first bool
		after string
	}{
		{"INT NULL", false, ""},
		{"VARCHAR(40) NOT NULL DEFAULT 'x' FIRST", true, ""},
		{"INT AFTER id", false, "id"},
		{"INT AFTER `my col`", false, "my col"},
		{"VARCHAR(40) DEFAULT 'AFTER id' COMMENT 'FIRST'", false, ""},
		{"ENUM('FIRST','AFTER') NULL", false, ""},
		{"INT COMMENT 'x' AFTER `first`", false, "first"},
	} {
		first, after := AddedColumnPlace(c.def)
		if first != c.first || after != c.after {
			t.Errorf("AddedColumnPlace(%q) = %v, %q; want %v, %q", c.def, first, after, c.first, c.after)
		}
	}
}

package streamrun

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
)

func table3851(cols ...string) *metadata.TableMeta {
	tm := &metadata.TableMeta{Schema: "s", Table: "t"}
	for i, name := range cols {
		c := metadata.ColumnMeta{Name: strings.TrimSuffix(name, "!"), OrdinalPosition: i + 1, DataType: "int", ColumnType: "int", IsNullable: "YES"}
		if i == 0 {
			c.IsPK = true
			tm.PKColumns = []string{c.Name}
		}
		// "x!" is x as the snapshot just taken has it: another definition.
		if strings.HasSuffix(name, "!") {
			c.DataType, c.ColumnType = "varchar", "varchar(80)"
		}
		tm.Columns = append(tm.Columns, c)
	}
	return tm
}

func TestColumnsAfterAlter_3851(t *testing.T) {
	for _, c := range []struct {
		name     string
		was, now []string
		query    string
		want     string // names in order; "(x)" a place with no definition; "x!" taken from now
		why      string
	}{
		{"add, still there", []string{"id", "a"}, []string{"id", "a", "m!", "z"}, "ALTER TABLE t ADD COLUMN m VARCHAR(80) NULL", "id a m!", ""},
		{"add first", []string{"id", "a"}, []string{"m!", "id", "a"}, "ALTER TABLE t ADD m VARCHAR(80) FIRST", "m! id a", ""},
		{"add after a column", []string{"id", "a", "b"}, []string{"id", "a", "m!", "b"}, "ALTER TABLE t ADD COLUMN m VARCHAR(80) NULL AFTER `a`", "id a m! b", ""},
		{"two adds, the second after the first", []string{"id", "a"}, []string{"id", "m!", "k!", "a"}, "ALTER TABLE t ADD m VARCHAR(80) AFTER id, ADD k VARCHAR(80) AFTER m", "id m! k! a", ""},
		{"add, dropped since: a place with no definition", []string{"id", "a"}, []string{"id", "a"}, "ALTER TABLE t ADD COLUMN m VARCHAR(80) NULL", "id a (m)", ""},
		{"add after a place with no definition", []string{"id", "(m)", "a"}, []string{"id", "a", "k!"}, "ALTER TABLE t ADD COLUMN k VARCHAR(80) AFTER m", "id (m) k! a", ""},
		{"drop", []string{"id", "a", "b"}, []string{"id", "b", "z"}, "ALTER TABLE t DROP COLUMN a", "id b", ""},
		{"drop a place with no definition", []string{"id", "a", "(m)"}, []string{"id", "a"}, "ALTER TABLE t DROP COLUMN m", "id a", ""},
		{"modify takes the definition from now", []string{"id", "a", "b"}, []string{"id", "a!", "b", "z"}, "ALTER TABLE t MODIFY a VARCHAR(80) NOT NULL", "id a! b", ""},
		{"with another schema named", []string{"id", "a"}, []string{"id"}, "ALTER TABLE s.t DROP a", "id", ""},

		{"add of a column already there", []string{"id", "m"}, []string{"id", "m"}, "ALTER TABLE t ADD COLUMN m INT", "", "was already there"},
		{"add after a column not there", []string{"id"}, []string{"id", "m"}, "ALTER TABLE t ADD COLUMN m INT AFTER nope", "", "was not there"},
		{"drop of a column not there", []string{"id"}, []string{"id"}, "ALTER TABLE t DROP COLUMN nope", "", "was not there"},
		{"drop of the key", []string{"id", "a"}, []string{"a"}, "ALTER TABLE t DROP COLUMN id", "", "primary key"},
		{"modify that moves the column", []string{"id", "a", "b"}, []string{"id", "b", "a"}, "ALTER TABLE t MODIFY a INT AFTER b", "", "moves column a"},
		{"modify of a column gone since", []string{"id", "a"}, []string{"id"}, "ALTER TABLE t MODIFY a BIGINT", "", "gone from the source"},
		{"two kinds of clause", []string{"id", "a"}, []string{"id", "m"}, "ALTER TABLE t ADD COLUMN m INT, DROP COLUMN a", "", "does more than"},
		{"a change of name", []string{"id", "a"}, []string{"id", "b"}, "ALTER TABLE t CHANGE a b INT", "", "does more than"},
		{"an index beside the column", []string{"id", "a"}, []string{"id", "a", "m"}, "ALTER TABLE t ADD COLUMN m INT, ADD INDEX (m)", "", "does more than"},
		{"another table", []string{"id", "a"}, []string{"id"}, "ALTER TABLE other DROP COLUMN a", "", "names another table"},
	} {
		t.Run(c.name, func(t *testing.T) {
			was := table3851()
			for i, name := range c.was {
				col := metadata.ColumnMeta{Name: name, OrdinalPosition: i + 1, DataType: "int", ColumnType: "int", IsNullable: "YES", IsPK: i == 0}
				if strings.HasPrefix(name, "(") {
					col = metadata.ColumnMeta{Name: strings.Trim(name, "()"), NotRecorded: true}
				}
				was.Columns = append(was.Columns, col)
			}
			was.PKColumns = []string{"id"}
			now := table3851(c.now...)
			for i := range now.Columns {
				now.Columns[i].IsPK = now.Columns[i].Name == "id"
			}
			got, why := columnsAfterAlter(was, now, parser.Event{Schema: "s", Table: "t", DDLType: parser.DDLAlterTable, DDLQuery: c.query})
			if c.why != "" {
				if got != nil || !strings.Contains(why, c.why) {
					t.Fatalf("columnsAfterAlter = %v, %q; want no columns and a reason with %q", got, why, c.why)
				}
				return
			}
			if why != "" {
				t.Fatalf("columnsAfterAlter: %s", why)
			}
			var names []string
			ordinal := 0
			for _, col := range got.Columns {
				switch {
				case col.NotRecorded:
					names = append(names, "("+col.Name+")")
					continue
				case col.DataType == "varchar":
					names = append(names, col.Name+"!")
				default:
					names = append(names, col.Name)
				}
				if ordinal++; col.OrdinalPosition != ordinal {
					t.Errorf("column %s has ordinal %d, want %d", col.Name, col.OrdinalPosition, ordinal)
				}
			}
			if strings.Join(names, " ") != c.want {
				t.Errorf("columns after the statement = %q, want %q", strings.Join(names, " "), c.want)
			}
			if strings.Join(got.PKColumns, ",") != "id" {
				t.Errorf("the key = %v, want id", got.PKColumns)
			}
			if len(was.Columns) != len(c.was) {
				t.Error("the columns before the statement were changed")
			}
		})
	}
}

// With nothing to compare with, or a statement whose table is not known,
// the snapshot is used as taken.
func TestShapesAtStatement_usesTheSnapshotAsTaken_3851(t *testing.T) {
	taken := metadata.NewResolverFromTables(2, map[string]*metadata.TableMeta{"s.t": table3851("id", "a", "b")})
	prev := metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{"s.t": table3851("id", "a")})
	ev := parser.Event{Schema: "s", Table: "", DDLType: parser.DDLAlterTable}
	if got := shapesAtStatement(nil, prev, taken, ev); got != taken {
		t.Error("a statement with no table changed the snapshot")
	}
	if got := shapesAtStatement(nil, nil, taken, parser.Event{Schema: "s", Table: "x"}); got != taken {
		t.Error("no previous resolver, and the snapshot was changed")
	}
	// Every table as capture was reading it: nothing to do, and no index is
	// asked (the nil would panic).
	same := metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{"s.t": table3851("id", "a", "b")})
	if got := shapesAtStatement(nil, same, taken, parser.Event{Schema: "s", Table: "other", DDLType: parser.DDLCreateTable}); got != taken {
		t.Error("tables capture was already reading with these columns changed the snapshot")
	}
}

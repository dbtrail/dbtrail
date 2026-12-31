package ddltext

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
)

func TestRenamedColumns_3749(t *testing.T) {
	for _, c := range []struct {
		q    string
		want string // the renames as from>to, comma-joined; "" when not read
	}{
		{"ALTER TABLE t RENAME COLUMN a TO b", "a>b"},
		{"alter table t rename column a to b", "a>b"},
		{"ALTER TABLE `shop`.`t` RENAME COLUMN `a` TO `b`, RENAME COLUMN c TO d", "a>b,c>d"},
		{"ALTER TABLE t RENAME COLUMN a TO b, ALGORITHM=INSTANT, LOCK=NONE;", "a>b"},
		{"ALTER TABLE t\n  RENAME   COLUMN  a  TO  b /* why */", "a>b"},
		{"ALTER TABLE t RENAME COLUMN `to` TO `column`", "to>column"},
		{"ALTER TABLE t RENAME COLUMN `a b` TO `c d`", "a b>c d"},
		{"ALTER TABLE t RENAME COLUMN a TO Total", "a>Total"},
		{"ALTER TABLE t CHANGE COLUMN a b INT", "a>b=INT"},
		{"ALTER TABLE t CHANGE `a` `b` VARCHAR(8) NOT NULL DEFAULT 'x', RENAME COLUMN c TO d", "a>b=VARCHAR(8) NOT NULL DEFAULT 'x',c>d"},
		{"ALTER TABLE t CHANGE COLUMN `column` c INT, ALGORITHM=COPY", "column>c=INT"},

		{"ALTER TABLE t RENAME a TO b", ""},
		{"ALTER TABLE t RENAME TO u", ""},
		{"ALTER TABLE t RENAME AS u", ""},
		{"ALTER TABLE t RENAME u", ""},
		{"ALTER TABLE t RENAME INDEX a TO b", ""},
		{"ALTER TABLE t RENAME KEY a TO b", ""},
		{"ALTER TABLE t CHANGE a a INT", ""},
		{"ALTER TABLE t CHANGE a A INT", ""},
		{"ALTER TABLE t CHANGE a b", ""},
		{"ALTER TABLE t CHANGE a INT", ""},
		{"ALTER TABLE t CHANGE COLUMN IF EXISTS a b INT", ""},
		{"ALTER TABLE t CHANGE a b INT PRIMARY KEY", ""},
		{"ALTER TABLE t CHANGE a b INT, CHANGE b c INT", ""},
		{"ALTER TABLE t CHANGE a b INT, MODIFY c INT", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, RENAME COLUMN b TO a", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, RENAME COLUMN b TO c", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, RENAME COLUMN c TO B", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, RENAME COLUMN A TO c", ""},
		{"ALTER TABLE t RENAME COLUMN a TO A", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, ADD COLUMN c INT", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, DROP COLUMN c", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b, RENAME TO u", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b RENAME COLUMN c TO d", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b FIRST", ""},
		{"ALTER TABLE t RENAME COLUMN a b", ""},
		{"ALTER TABLE t RENAME COLUMN a TO", ""},
		{"ALTER TABLE t RENAME COLUMN a", ""},
		{"ALTER TABLE t RENAME COLUMN", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b,", ""},
		{"ALTER TABLE t RENAME COLUMN a TO 'b'", ""},
		{"ALTER TABLE t", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b; DROP TABLE t", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b /*!50700 , DROP COLUMN c */", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b -- , DROP COLUMN c", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b # x", ""},
		{"ALTER TABLE t RENAME COLUMN a TO `b\\`", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b /* open", ""},
		{"ALTER TABLE t RENAME COLUMN a TO b" + strings.TrimSpace(event.QueryTextTruncationMarker), ""},
		{"RENAME TABLE t TO u", ""},
		{"CREATE TABLE t (a INT)", ""},
		{"", ""},
	} {
		tbl, renames, ok := RenamedColumns(c.q, "shop")
		var parts []string
		for _, r := range renames {
			part := r.From + ">" + r.To
			if r.Definition != "" {
				part += "=" + r.Definition
			}
			parts = append(parts, part)
		}
		got := strings.Join(parts, ",")
		if ok != (c.want != "") || got != c.want {
			t.Errorf("%q: %q ok=%v, want %q", c.q, got, ok, c.want)
		}
		if ok && (tbl.Schema != "shop" || tbl.Table != "t") {
			t.Errorf("%q: table %q.%q", c.q, tbl.Schema, tbl.Table)
		}
	}
}

// A statement is of one kind only: what RenamedColumns reads, AddedColumns
// and DroppedColumns do not, and the other way round.
func TestRenamedColumnsReadsNoOtherKind_3749(t *testing.T) {
	for _, q := range []string{
		"ALTER TABLE t RENAME COLUMN a TO b",
		"ALTER TABLE t ADD COLUMN a INT",
		"ALTER TABLE t DROP COLUMN a",
	} {
		_, _, adds := AddedColumns(q, "shop")
		_, _, drops := DroppedColumns(q, "shop")
		_, _, renames := RenamedColumns(q, "shop")
		n := 0
		for _, ok := range []bool{adds, drops, renames} {
			if ok {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%q: read as add=%v drop=%v rename=%v", q, adds, drops, renames)
		}
	}
}

// ColumnRenames reads the renames of a statement that does other things too.
func TestColumnRenames_3935(t *testing.T) {
	for q, want := range map[string]string{
		"ALTER TABLE t RENAME COLUMN a TO b, MODIFY c datetime(6)":             "a>b",
		"alter table s.t change `a` b varchar(20) not null first, add d int":   "a>b",
		"ALTER TABLE t CHANGE a a bigint, RENAME COLUMN c TO d, DROP COLUMN e": "c>d",
		"ALTER TABLE t ADD COLUMN x int":                                       "",
		"ALTER TABLE t RENAME TO u":                                            "",
		"ALTER TABLE t RENAME COLUMN a TO b, RENAME COLUMN b TO a":             "refused",
	} {
		_, renames, ok := ColumnRenames(q, "s")
		got := ""
		for _, r := range renames {
			got += r.From + ">" + r.To
		}
		if !ok {
			got = "refused"
		}
		if got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

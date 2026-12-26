package ddltext

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
)

func TestModifiedColumns_3749(t *testing.T) {
	for _, c := range []struct {
		q    string
		want string // name=definition, joined by "; "; "" when not read
	}{
		{"ALTER TABLE t MODIFY COLUMN a BIGINT NOT NULL", "a=BIGINT NOT NULL"},
		{"alter table t modify a bigint", "a=bigint"},
		{"ALTER TABLE `shop`.`t` MODIFY `a` VARCHAR(64) NULL DEFAULT 'x', MODIFY COLUMN b BIGINT UNSIGNED NOT NULL DEFAULT 0", "a=VARCHAR(64) NULL DEFAULT 'x'; b=BIGINT UNSIGNED NOT NULL DEFAULT 0"},
		{"ALTER TABLE t MODIFY a BIGINT, ALGORITHM=COPY, LOCK=SHARED;", "a=BIGINT"},
		{"ALTER TABLE t\n  MODIFY   COLUMN  a   BIGINT /* why */", "a=BIGINT"},
		{"ALTER TABLE t MODIFY COLUMN `column` INT", "column=INT"},
		{"ALTER TABLE t MODIFY a BIGINT AFTER b", "a=BIGINT AFTER b"},
		{"ALTER TABLE t MODIFY a BIGINT COMMENT 'it''s'", "a=BIGINT COMMENT 'it''s'"},
		{"ALTER TABLE t CHANGE a a BIGINT", "a=BIGINT"},
		{"ALTER TABLE t CHANGE COLUMN `a` a BIGINT NOT NULL, MODIFY b INT", "a=BIGINT NOT NULL; b=INT"},
		{"ALTER TABLE t CHANGE COLUMN `column` `column` INT", "column=INT"},

		{"ALTER TABLE t MODIFY COLUMN IF EXISTS a BIGINT", ""},
		{"ALTER TABLE t MODIFY a", ""},
		{"ALTER TABLE t MODIFY COLUMN", ""},
		{"ALTER TABLE t MODIFY a BIGINT PRIMARY KEY", ""},
		{"ALTER TABLE t MODIFY a BIGINT, MODIFY A INT", ""},
		{"ALTER TABLE t MODIFY a BIGINT, ADD COLUMN b INT", ""},
		{"ALTER TABLE t MODIFY a BIGINT, DROP COLUMN b", ""},
		{"ALTER TABLE t MODIFY a BIGINT, ADD INDEX ix (a)", ""},
		{"ALTER TABLE t MODIFY a BIGINT, RENAME TO u", ""},
		{"ALTER TABLE t MODIFY a BIGINT MODIFY b INT", ""},
		{"ALTER TABLE t MODIFY a BIGINT DROP COLUMN b", ""},
		{"ALTER TABLE t CHANGE COLUMN a b BIGINT", ""},
		{"ALTER TABLE t CHANGE a A BIGINT", ""},
		{"ALTER TABLE t CHANGE COLUMN IF EXISTS a a BIGINT", ""},
		{"ALTER TABLE t CHANGE a BIGINT", ""},
		{"ALTER TABLE t CHANGE a a", ""},
		{"ALTER TABLE t CHANGE a a BIGINT, CHANGE a a INT", ""},
		{"ALTER TABLE t ALTER COLUMN a SET DEFAULT 5", ""},
		{"ALTER TABLE t MODIFY a BIGINT,", ""},
		{"ALTER TABLE t", ""},
		{"ALTER TABLE t MODIFY a BIGINT; DROP TABLE t", ""},
		{"ALTER TABLE t MODIFY a BIGINT /*!50700 , DROP COLUMN b */", ""},
		{"ALTER TABLE t MODIFY a BIGINT -- , DROP COLUMN b", ""},
		{"ALTER TABLE t MODIFY a BIGINT # x", ""},
		{"ALTER TABLE t MODIFY a VARCHAR(8) DEFAULT 'a\\'b'", ""},
		{"ALTER TABLE t MODIFY a BIGINT /* open", ""},
		{"ALTER TABLE t MODIFY a BIGINT" + strings.TrimSpace(event.QueryTextTruncationMarker), ""},
		{"CREATE TABLE t (a INT)", ""},
		{"", ""},
	} {
		tbl, defs, ok := ModifiedColumns(c.q, "shop")
		var parts []string
		for _, d := range defs {
			parts = append(parts, d.Name+"="+d.Definition)
		}
		got := strings.Join(parts, "; ")
		if ok != (c.want != "") || got != c.want {
			t.Errorf("%q: %q ok=%v, want %q", c.q, got, ok, c.want)
		}
		if ok && (tbl.Schema != "shop" || tbl.Table != "t") {
			t.Errorf("%q: table %q.%q", c.q, tbl.Schema, tbl.Table)
		}
	}
}

// A statement is of one kind only.
func TestModifiedColumnsReadsNoOtherKind_3749(t *testing.T) {
	for _, q := range []string{
		"ALTER TABLE t MODIFY COLUMN a BIGINT",
		"ALTER TABLE t RENAME COLUMN a TO b",
		"ALTER TABLE t ADD COLUMN a INT",
		"ALTER TABLE t DROP COLUMN a",
	} {
		_, _, adds := AddedColumns(q, "shop")
		_, _, drops := DroppedColumns(q, "shop")
		_, _, renames := RenamedColumns(q, "shop")
		_, _, modifies := ModifiedColumns(q, "shop")
		n := 0
		for _, ok := range []bool{adds, drops, renames, modifies} {
			if ok {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%q: read as add=%v drop=%v rename=%v modify=%v", q, adds, drops, renames, modifies)
		}
	}
}

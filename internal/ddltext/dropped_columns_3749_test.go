package ddltext

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
)

func TestDroppedColumns_3749(t *testing.T) {
	for _, c := range []struct {
		q    string
		want string // the columns, comma-joined; "" when not read
	}{
		{"ALTER TABLE t DROP COLUMN a", "a"},
		{"alter table t drop a", "a"},
		{"ALTER TABLE `shop`.`t` DROP COLUMN `a`, DROP `b`", "a,b"},
		{"ALTER TABLE t DROP COLUMN a, ALGORITHM=INSTANT, LOCK=NONE;", "a"},
		{"ALTER TABLE t\n  DROP   COLUMN  a /* why */", "a"},
		{"ALTER TABLE t DROP COLUMN `key`", "key"},
		{"ALTER TABLE t DROP `index`", "index"},
		{"ALTER TABLE t DROP COLUMN `a b`", "a b"},

		{"ALTER TABLE t DROP COLUMN IF EXISTS a", ""},
		{"ALTER TABLE t DROP KEY k", ""},
		{"ALTER TABLE t DROP INDEX k", ""},
		{"ALTER TABLE t DROP PRIMARY KEY", ""},
		{"ALTER TABLE t DROP FOREIGN KEY fk", ""},
		{"ALTER TABLE t DROP CONSTRAINT c", ""},
		{"ALTER TABLE t DROP CHECK c", ""},
		{"ALTER TABLE t DROP PARTITION p0", ""},
		{"ALTER TABLE t DROP SYSTEM VERSIONING", ""},
		{"ALTER TABLE t DROP COLUMN a RESTRICT", ""},
		{"ALTER TABLE t DROP COLUMN a CASCADE", ""},
		{"ALTER TABLE t DROP COLUMN a, DROP COLUMN A", ""},
		{"ALTER TABLE t DROP COLUMN a, ADD COLUMN b INT", ""},
		{"ALTER TABLE t DROP COLUMN a, DROP KEY k", ""},
		{"ALTER TABLE t DROP COLUMN a, RENAME TO u", ""},
		{"ALTER TABLE t DROP COLUMN a DROP COLUMN b", ""},
		{"ALTER TABLE t DROP COLUMN", ""},
		{"ALTER TABLE t DROP COLUMN a,", ""},
		{"ALTER TABLE t", ""},
		{"ALTER TABLE t DROP COLUMN a; DROP TABLE t", ""},
		{"ALTER TABLE t DROP COLUMN a /*!50700 , DROP COLUMN b */", ""},
		{"ALTER TABLE t DROP COLUMN a -- , DROP COLUMN b", ""},
		{"ALTER TABLE t DROP COLUMN a # x", ""},
		{"ALTER TABLE t DROP COLUMN `a\\`", ""},
		{"ALTER TABLE t DROP COLUMN a /* open", ""},
		{"ALTER TABLE t DROP COLUMN a" + strings.TrimSpace(event.QueryTextTruncationMarker), ""},
		{"DROP TABLE t", ""},
		{"CREATE TABLE t (a INT)", ""},
		{"", ""},
	} {
		tbl, cols, ok := DroppedColumns(c.q, "shop")
		got := strings.Join(cols, ",")
		if ok != (c.want != "") || got != c.want {
			t.Errorf("%q: %q ok=%v, want %q", c.q, got, ok, c.want)
		}
		if ok && (tbl.Schema != "shop" || tbl.Table != "t") {
			t.Errorf("%q: table %q.%q", c.q, tbl.Schema, tbl.Table)
		}
	}
}

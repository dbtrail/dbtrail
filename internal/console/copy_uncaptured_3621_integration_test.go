//go:build integration

package console

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3621: the copy holds a table capture leaves out as its full read left it.
// Once the source has changed it, a statement that reads it goes to MySQL on
// a routed connection, and is answered with a warning on one that is not, in
// fast and in fresh mode.
func TestIntegrationPortUncapturedTable_3621(t *testing.T) {
	for _, mode := range []string{"off", "on"} {
		t.Run("fresh mode "+mode, func(t *testing.T) {
			r := newUnsaidRig(t)
			t.Setenv("BINTRAIL_SQL_TAILS", mode)
			keyed := r.table(nil)
			noKey := func() views.BaselineTable {
				var md map[string]string
				tbl := r.table(func(m map[string]string) { md = m })
				ddl := "CREATE TABLE `" + tbl.Table + "` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL\n) ENGINE=InnoDB;\n"
				md[baseline.MetaKeyCreateTableSQL] = ddl
				r.write(tbl.Path, ddl, md)
				return tbl
			}
			nk, quiet := noKey(), noKey()
			ledger := func(at time.Time, extra string, tables ...string) string {
				return fmt.Sprintf(`{"table_excluded_from_snapshot":{"count":3,"last_at":%q,"tables":["%s"]%s}}`,
					at.UTC().Format(time.RFC3339), strings.Join(tables, `","`), extra)
			}
			after, before := r.stamp.Add(time.Hour), r.stamp.Add(-time.Hour)
			name := "shop." + nk.Table
			for _, tc := range []struct {
				name, ledger, from string
				old                bool
			}{
				{"written since the read", ledger(after, "", name), name, true},
				{"named in capitals", ledger(after, "", strings.ToUpper(name)), name, true},
				{"a list cut short", ledger(after, `,"tables_truncated":true`, "shop.other"), name, true},
				{"joined to a table with a key", ledger(after, "", name), "shop." + keyed.Table + " k JOIN " + name + " n ON n.id = k.id", true},
				{"a record that cannot be read", `[]`, name, true},
				{"written before the read only", ledger(before, "", name), name, false},
				{"nothing left out", `{}`, name, false},
				{"another one nobody writes to", ledger(after, "", name), "shop." + quiet.Table, false},
				{"a table with a key", ledger(after, "", name), "shop." + keyed.Table, false},
			} {
				testutil.MustExec(t, r.db, "UPDATE stream_state SET capture_skips = ? WHERE id = 1", tc.ledger)
				for _, sc := range sessions3215 {
					t.Run(tc.name+", "+sc.name, func(t *testing.T) {
						q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
						res, err := q.Run(context.Background(), "SELECT COUNT(*) FROM "+tc.from, "", sc.sess)
						var changed *sqlsandbox.MayHaveChangedError
						sent := errors.As(err, &changed)
						told := strings.Contains(res.Note, "not captured")
						if sent {
							t.Logf("to MySQL: %s", changed.Reason)
						} else {
							t.Logf("note: %s", res.Note)
						}
						if err != nil && !sent {
							t.Fatal(err)
						}
						wantSent := tc.old && sc.sess.StrictStar
						if mine := sent && strings.Contains(changed.Reason, "not captured"); mine != wantSent {
							t.Errorf("sent to MySQL for it: %v, want %v", mine, wantSent)
						}
						if want := tc.old && !sc.sess.StrictStar; told != want {
							t.Errorf("told: %v, want %v (%q)", told, want, res.Note)
						}
						if !sent && fmt.Sprint(res.Rows) != "[[1]]" {
							t.Errorf("rows %v", res.Rows)
						}
					})
				}
			}
		})
	}
}

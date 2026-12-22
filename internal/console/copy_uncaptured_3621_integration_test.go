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
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3621: once an update has published a table capture leaves out as its full
// read left it, a statement that reads it goes to MySQL on a routed
// connection, and is answered with a warning on one that is not and on the
// SQL page, in fast and in fresh mode.
func TestIntegrationPortUncapturedTable_3621(t *testing.T) {
	const noKeyDDL = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL\n) ENGINE=InnoDB;\n"
	const myISAM = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=MyISAM;\n"
	const unique = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  UNIQUE KEY `id` (`id`)\n) ENGINE=InnoDB;\n"
	for _, mode := range []string{"off", "on"} {
		t.Run("fresh mode "+mode, func(t *testing.T) {
			r := newUnsaidRig(t)
			t.Setenv("BINTRAIL_SQL_TAILS", mode)
			table := func(ddl string, before time.Duration) string {
				var md map[string]string
				tbl := r.table(func(m map[string]string) { md = m })
				snapshot, ok := reconstruct.SnapshotDirTime(tbl.Path)
				if !ok {
					t.Fatalf("no time in %s", tbl.Path)
				}
				ddl = strings.Replace(ddl, "`T`", "`"+tbl.Table+"`", 1)
				md[baseline.MetaKeyCreateTableSQL] = ddl
				md[baseline.MetaKeySnapshotTimestamp] = snapshot.Add(-before).Format(time.RFC3339)
				if before < 0 {
					delete(md, baseline.MetaKeySnapshotTimestamp)
				}
				r.write(tbl.Path, ddl, md)
				return "shop." + tbl.Table
			}
			keyed := "shop." + r.table(nil).Table
			carried := table(noKeyDDL, time.Hour)
			for _, tc := range []struct {
				name, from string
				old        bool
			}{
				{"kept by an update", carried, true},
				{"not on InnoDB", table(myISAM, time.Hour), true},
				{"joined to a table with a key", keyed + " k JOIN " + carried + " n ON n.id = k.id", true},
				{"only in the copy, beside a WITH that reads another", "(WITH x AS (SELECT id FROM " + keyed + "), y AS (SELECT id FROM x) SELECT id FROM y) z", false},
				{"in a WITH that reads another", "(WITH x AS (SELECT id FROM " + carried + "), y AS (SELECT id FROM x) SELECT id FROM y) z", true},
				{"no time of its read", table(noKeyDDL, -1), true},
				{"read with this snapshot", table(noKeyDDL, 0), false},
				{"a unique index that stands for the key", table(unique, time.Hour), false},
				{"a table with a key", keyed, false},
			} {
				stmt := "SELECT COUNT(*) FROM " + tc.from
				for _, sc := range sessions3215 {
					t.Run(tc.name+", "+sc.name, func(t *testing.T) {
						q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
						res, err := q.Run(context.Background(), stmt, "", sc.sess)
						var changed *sqlsandbox.MayHaveChangedError
						sent := errors.As(err, &changed)
						if sent {
							t.Logf("to MySQL: %s", changed.Reason)
						} else {
							t.Logf("note: %s", res.Note)
						}
						if err != nil && !sent {
							t.Fatal(err)
						}
						if mine, want := sent && strings.Contains(changed.Reason, "not captured"), tc.old && sc.sess.StrictStar; mine != want {
							t.Errorf("sent to MySQL for it: %v, want %v", mine, want)
						}
						if told, want := strings.Contains(res.Note, "may hold old rows"), tc.old && !sc.sess.StrictStar; told != want {
							t.Errorf("told: %v, want %v (%q)", told, want, res.Note)
						}
						if !sent && fmt.Sprint(res.Rows) != "[[1]]" {
							t.Errorf("rows %v", res.Rows)
						}
					})
				}
				t.Run(tc.name+", SQL page", func(t *testing.T) {
					out, err := r.s.runSQL(context.Background(), r.b, "u", stmt, "", 0, r.s.sqlCopySession(r.b))
					if err != nil {
						t.Fatal(err)
					}
					if told := strings.Contains(out.OlderCopyNote, "may hold old rows"); told != tc.old {
						t.Errorf("told: %v, want %v (%q)", told, tc.old, out.OlderCopyNote)
					}
				})
			}
		})
	}
}

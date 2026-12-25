//go:build integration

package consoleapp

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... RENAME COLUMN on the source, then one ordinary update:
// the update publishes the table with the column under its new name, from
// the previous copy, and the rows stay the source's (#3749). End to end,
// with and without table deltas: the real mydumper, capture and fold.
func TestIntegrationUpdateRenamesAColumn_3749(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		name := "rewrite"
		if deltas {
			name = "table deltas"
		}
		t.Run(name, func(t *testing.T) {
			r := newRereadRig(t)
			r.req.TableDeltas = deltas
			update := func(what string) {
				t.Helper()
				r.captured(t)
				r.savedPast(t)
				waitReadSaved3757(t, r)
				if st := r.refresh(r.req); st.State != "succeeded" {
					t.Fatalf("%s: the update: %q (%s)", what, st.State, st.LastError)
				}
			}
			// The stored statement has the new name, not the old one, and
			// is one the server runs.
			check := func(what, table, gone string, want ...string) {
				t.Helper()
				def := footer3757(t, r, table)
				if strings.Contains(def, "`"+gone+"`") {
					t.Fatalf("%s: the snapshot's definition of %s still has %s:\n%s", what, table, gone, def)
				}
				for _, w := range want {
					if !strings.Contains(def, w) {
						t.Fatalf("%s: the snapshot's definition of %s lacks %q:\n%s", what, table, w, def)
					}
				}
				stmt := strings.TrimSuffix(def[len(statementHead3757(t, def)):], ";\n")
				testutil.MustExec(t, r.src, strings.Replace(stmt, "CREATE TABLE `"+table+"`", "CREATE TABLE `"+table+"_restored`", 1))
				testutil.MustExec(t, r.src, "DROP TABLE "+table+"_restored")
				wantSource3749(t, r)
			}

			// Rows changed before the rename and after it, in one window.
			testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
			testutil.MustExec(t, r.src, "ALTER TABLE orders RENAME COLUMN n TO qty")
			testutil.MustExec(t, r.src, "UPDATE orders SET qty = qty + 7, val = 'after' WHERE id = 6")
			testutil.MustExec(t, r.src, "INSERT INTO orders (id, val, qty) VALUES (9001, 'new', 42)")
			testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 7")
			update("orders")
			check("orders", "orders", "n", "`qty` int NOT NULL")

			// No row of the table changed, and two columns renamed by one
			// statement: the file is not carried as it was.
			testutil.MustExec(t, r.src, "ALTER TABLE plain RENAME COLUMN n TO qty, RENAME COLUMN val TO label, ALGORITHM=INPLACE")
			update("plain")
			check("plain", "plain", "n", "`qty` int NOT NULL", "`label` varchar(40) NOT NULL")

			// A key names the column: the definition is the one capture
			// recorded, with the key as the server left it.
			testutil.MustExec(t, r.src, "ALTER TABLE items ADD INDEX ix_nv (n, val), ADD INDEX ix_n (n)")
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'keyed' WHERE id = 3")
			update("items, the keys")
			if def := footer3757(t, r, "items"); !strings.Contains(def, "KEY `ix_nv` (`n`,`val`)") {
				t.Fatalf("the keys are not in the snapshot's definition of items:\n%s", def)
			}
			testutil.MustExec(t, r.src, "UPDATE items SET n = 5 WHERE id = 2")
			testutil.MustExec(t, r.src, "ALTER TABLE items RENAME COLUMN n TO qty")
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'after', qty = 9 WHERE id = 4")
			update("items")
			check("items", "items", "n", "KEY `ix_nv` (`qty`,`val`)", "KEY `ix_n` (`qty`)")

			// The update after has nothing to do for the columns.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later', qty = 1 WHERE id = 4")
			update("the update after")
			check("the update after", "orders", "n", "`qty` int NOT NULL")
		})
	}
}

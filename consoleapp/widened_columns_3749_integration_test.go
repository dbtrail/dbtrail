//go:build integration

package consoleapp

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... MODIFY on the source that widens a column's type, then
// one ordinary update: the update publishes the table with the column under
// its new type, from the previous copy, and the rows stay the source's
// (#3749). End to end, with and without table deltas: the real mydumper,
// capture and fold.
func TestIntegrationUpdateWidensAColumn_3749(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		name := "rewrite"
		if deltas {
			name = "table deltas"
		}
		t.Run(name, func(t *testing.T) {
			r := newRereadRig(t)
			r.req.TableDeltas = deltas
			// quiet: no row change of any table is made after the
			// statement before the update runs.
			update := func(what string, quiet bool) {
				t.Helper()
				if !quiet {
					r.captured(t)
				}
				r.savedPast(t)
				waitReadSaved3757(t, r)
				if st := r.refresh(r.req); st.State != "succeeded" {
					t.Fatalf("%s: the update: %q (%s)", what, st.State, st.LastError)
				}
			}
			// The stored statement has the new definition, and is one the
			// server runs.
			check := func(what, table string, want ...string) {
				t.Helper()
				def := footer3757(t, r, table)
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

			// Rows changed before the statement and after it, in one
			// window, the ones after with values the old type cannot hold.
			testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
			testutil.MustExec(t, r.src, "ALTER TABLE orders MODIFY COLUMN n BIGINT NOT NULL")
			testutil.MustExec(t, r.src, "UPDATE orders SET n = 5000000000, val = 'after' WHERE id = 6")
			testutil.MustExec(t, r.src, "INSERT INTO orders (id, val, n) VALUES (9001, 'new', -5000000000)")
			testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 7")
			update("orders", false)
			check("orders", "orders", "`n` bigint NOT NULL")

			// No row of the table changed, and two columns modified by one
			// statement: the file is not carried as it was.
			testutil.MustExec(t, r.src, "ALTER TABLE plain MODIFY val VARCHAR(80) NOT NULL DEFAULT 'none', MODIFY n BIGINT NOT NULL DEFAULT 7, ALGORITHM=COPY")
			update("plain", false)
			check("plain", "plain", "`val` varchar(80) NOT NULL DEFAULT 'none'", "`n` bigint NOT NULL DEFAULT '7'")

			// No row change of any table after the statement: the update
			// reaches it by capture's saved position.
			testutil.MustExec(t, r.src, "UPDATE items SET n = 5 WHERE id = 2")
			testutil.MustExec(t, r.src, "ALTER TABLE items MODIFY n BIGINT NULL")
			waitRecorded3749(t, r, "items MODIFY")
			update("items, nothing after the statement", true)
			check("items", "items", "`n` bigint DEFAULT NULL")

			// The update after has nothing to do for the columns.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later', n = 9000000000 WHERE id = 4")
			testutil.MustExec(t, r.src, "UPDATE items SET n = NULL WHERE id = 3")
			update("the update after", false)
			check("the update after", "orders", "`n` bigint NOT NULL")
		})
	}
}

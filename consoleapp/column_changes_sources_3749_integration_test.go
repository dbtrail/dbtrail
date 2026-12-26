//go:build integration

package consoleapp

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// On a MariaDB source, an ALTER TABLE that only adds columns, only drops
// them, only renames them or only widens them, then one ordinary update: the
// update publishes the table in its new shape from the previous copy, and
// the rows stay the source's (#3749). End to end, with and without table
// deltas: the real mydumper, capture and fold. Capture runs by GTID there.
func TestIntegrationMariaDBUpdateAppliesColumnChanges_3749(t *testing.T) {
	columnChangesOn3749(t, "mariadb", "int(11)", "bigint(20)", "DEFAULT 3")
}

// The same on a MySQL source that runs with gtid_mode=ON, where capture
// saves a GTID set and a position that can sit inside a transaction. Run by
// hand: it needs that second MySQL (BINTRAIL_TEST_GTID_SOURCE_DSN) and a
// mydumper on PATH, which no CI shard has together.
func TestIntegrationGTIDSourceUpdateAppliesColumnChanges_3749(t *testing.T) {
	columnChangesOn3749(t, "gtid", "int", "bigint", "DEFAULT '3'")
}

// columnChangesOn3749 runs the four column changes, and one with no row
// change after it, on the source newRereadRigOn names. intType and
// bigintType are how that server prints the two types, three how it prints
// an integer default of 3.
func columnChangesOn3749(t *testing.T, source, intType, bigintType, three string) {
	for _, deltas := range []bool{false, true} {
		name := "rewrite"
		if deltas {
			name = "table deltas"
		}
		t.Run(name, func(t *testing.T) {
			r := newRereadRigOn(t, source)
			r.req.TableDeltas = deltas
			// What this test is for: a capture that runs by GTID.
			var mode string
			if err := r.index.QueryRow("SELECT mode FROM stream_state WHERE id = 1").Scan(&mode); err != nil || mode != "gtid" {
				t.Fatalf("capture runs in mode %q (%v), want gtid", mode, err)
			}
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
			// The stored statement is one the server runs, with want in it
			// and without the names in gone.
			check := func(what, table string, gone []string, want ...string) {
				t.Helper()
				def := footer3757(t, r, table)
				for _, g := range gone {
					if strings.Contains(def, "`"+g+"`") {
						t.Fatalf("%s: the snapshot's definition of %s still has %s:\n%s", what, table, g, def)
					}
				}
				for _, w := range want {
					if !strings.Contains(def, w) {
						t.Fatalf("%s: the snapshot's definition of %s lacks %q:\n%s", what, table, w, def)
					}
				}
				stmt := strings.TrimSuffix(def[len(statementHead3757(t, def)):], ";\n")
				testutil.MustExec(t, r.src, strings.Replace(stmt, "CREATE TABLE `"+table+"`", "CREATE TABLE `"+table+"_restored`", 1))
				testutil.MustExec(t, r.src, "DROP TABLE "+table+"_restored")
				// Capture takes a schema snapshot of the source as it is
				// when it reads each of these two statements: it has to be
				// past them before the next ALTER TABLE runs, or the rows
				// changed before that ALTER are dropped for their shape.
				r.captured(t)
				wantSource3749(t, r)
			}

			// Added: rows changed before the statement and after it.
			testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
			testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN note VARCHAR(20) NULL, ADD COLUMN qty INT NOT NULL DEFAULT 3, "+
				"ADD COLUMN c0 INT NOT NULL, ADD COLUMN s0 VARCHAR(10) NOT NULL, ADD COLUMN s1 CHAR(3) NOT NULL DEFAULT 'abc', ADD COLUMN d0 DATE NULL")
			testutil.MustExec(t, r.src, "UPDATE orders SET note = 'after', qty = 9 WHERE id = 6")
			testutil.MustExec(t, r.src, "INSERT INTO orders (id, val, n, c0, s0, d0) VALUES (9001, 'new', 1, 4, 'x', '2026-01-02')")
			testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 7")
			update("orders, added", false)
			check("orders, added", "orders", nil, "`note` varchar(20) DEFAULT NULL", "`qty` "+intType+" NOT NULL "+three)

			// Dropped.
			testutil.MustExec(t, r.src, "UPDATE orders SET n = 7 WHERE id = 8")
			testutil.MustExec(t, r.src, "ALTER TABLE orders DROP COLUMN n")
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'after drop' WHERE id = 9")
			update("orders, dropped", false)
			check("orders, dropped", "orders", []string{"n"})

			// Renamed.
			testutil.MustExec(t, r.src, "UPDATE items SET n = 4 WHERE id = 2")
			testutil.MustExec(t, r.src, "ALTER TABLE items RENAME COLUMN n TO amount")
			testutil.MustExec(t, r.src, "UPDATE items SET amount = 11 WHERE id = 3")
			update("items, renamed", false)
			check("items, renamed", "items", []string{"n"}, "`amount` "+intType+" NOT NULL")

			// Widened, with values the old type cannot hold.
			testutil.MustExec(t, r.src, "UPDATE plain SET n = 2 WHERE id = 2")
			testutil.MustExec(t, r.src, "ALTER TABLE plain MODIFY COLUMN n BIGINT NOT NULL, CHANGE COLUMN val val VARCHAR(80) NOT NULL")
			testutil.MustExec(t, r.src, "UPDATE plain SET n = 5000000000 WHERE id = 3")
			update("plain, widened", false)
			check("plain, widened", "plain", nil, "`n` "+bigintType+" NOT NULL", "`val` varchar(80) NOT NULL")

			// Renamed by CHANGE COLUMN, with the definition the column has
			// and a comment it had not.
			testutil.MustExec(t, r.src, "UPDATE items SET amount = 6 WHERE id = 5")
			testutil.MustExec(t, r.src, "ALTER TABLE items CHANGE COLUMN amount total INT NOT NULL COMMENT 'was amount'")
			testutil.MustExec(t, r.src, "UPDATE items SET total = 12 WHERE id = 6")
			update("items, renamed by CHANGE", false)
			check("items, renamed by CHANGE", "items", []string{"amount"}, "`total` "+intType+" NOT NULL COMMENT 'was amount'")

			// Two types only MariaDB has, added as nullable columns.
			if source == "mariadb" {
				testutil.MustExec(t, r.src, "ALTER TABLE plain ADD COLUMN u UUID NULL, ADD COLUMN ip INET6 NULL")
				testutil.MustExec(t, r.src, "UPDATE plain SET u = '123e4567-e89b-12d3-a456-426655440000', ip = '2001:db8::ff00:42:8329' WHERE id = 4")
				update("plain, MariaDB's own types", false)
				check("plain, MariaDB's own types", "plain", nil, "`u` uuid DEFAULT NULL", "`ip` inet6 DEFAULT NULL")
			}

			// No row change of any table after the statement: the update
			// reaches it by capture's saved position.
			testutil.MustExec(t, r.src, "UPDATE items SET total = 5 WHERE id = 4")
			testutil.MustExec(t, r.src, "ALTER TABLE items ADD COLUMN flag INT NULL")
			waitRecorded3749(t, r, "items ADD")
			update("items, nothing after the statement", true)
			check("items, nothing after", "items", nil, "`flag` "+intType+" DEFAULT NULL")

			// The update after has nothing to do for the columns.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later', qty = 4 WHERE id = 4")
			testutil.MustExec(t, r.src, "UPDATE items SET flag = 1 WHERE id = 3")
			update("the update after", false)
			check("the update after", "orders", []string{"n"})
		})
	}
}

//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... DROP COLUMN on the source, then one ordinary update:
// the update publishes the table without the column, from the previous copy,
// and the rows stay the source's (#3749). End to end, with and without table
// deltas: the real mydumper, capture and fold.
func TestIntegrationUpdateDropsAColumn_3749(t *testing.T) {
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
			// The stored statement has no n, and is one the server runs.
			check := func(what, table string, want ...string) {
				t.Helper()
				def := footer3757(t, r, table)
				if strings.Contains(def, "`n`") {
					t.Fatalf("%s: the snapshot's definition of %s still has n:\n%s", what, table, def)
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

			// Rows changed before the DROP and after it, in one window.
			testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
			testutil.MustExec(t, r.src, "ALTER TABLE orders DROP COLUMN n")
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'after' WHERE id = 6")
			testutil.MustExec(t, r.src, "INSERT INTO orders (id, val) VALUES (9001, 'new')")
			testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 7")
			update("orders")
			check("orders", "orders")

			// No row of the table changed: the file is not carried as it was.
			testutil.MustExec(t, r.src, "ALTER TABLE plain DROP n, ALGORITHM=INPLACE")
			update("plain")
			check("plain", "plain")

			// A key names the column: the definition is the one capture
			// recorded, with the key as the server left it.
			testutil.MustExec(t, r.src, "ALTER TABLE items ADD INDEX ix_nv (n, val), ADD INDEX ix_n (n)")
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'keyed' WHERE id = 3")
			update("items, the keys")
			if def := footer3757(t, r, "items"); !strings.Contains(def, "KEY `ix_nv` (`n`,`val`)") {
				t.Fatalf("the keys are not in the snapshot's definition of items:\n%s", def)
			}
			testutil.MustExec(t, r.src, "ALTER TABLE items DROP COLUMN n")
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'after' WHERE id = 4")
			update("items")
			check("items", "items", "KEY `ix_nv` (`val`)")
			if def := footer3757(t, r, "items"); strings.Contains(def, "ix_n`") {
				t.Fatalf("a key left with no column is still in the definition of items:\n%s", def)
			}

			// The update after has nothing to do for the columns.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later' WHERE id = 4")
			update("the update after")
			check("the update after", "orders")
		})
	}
}

// wantSource3749 compares every table of the newest snapshot with the
// source, whatever columns each has: their names, in order, and every row.
// A table with a delta chain is read through it.
func wantSource3749(t *testing.T, r *rereadRig) {
	t.Helper()
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()
	read := func(db *sql.DB, q string) (cols []string, out []string) {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		if cols, err = rows.Columns(); err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			vals, ptrs := make([]any, len(cols)), make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					vals[i] = string(b)
				}
			}
			out = append(out, fmt.Sprint(vals...))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return cols, out
	}
	for _, table := range rereadRigTables {
		p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, table, time.Now().UTC().Add(time.Minute))
		if err != nil {
			t.Fatalf("FindBaseline(%s): %v", table, err)
		}
		src := fmt.Sprintf("parquet_scan('%s')", p)
		if chain, err := baseline.ListTableDelta(r.ctx, p); err == nil && chain != nil {
			posdel, upserts := baseline.TableDeltaGlobs(p)
			src = "(" + baseline.TableDeltaStateSQL("'"+p+"'", "'"+posdel+"'", "'"+upserts+"'", p, "") + ")"
		}
		// A file's columns are not in the table's order (its CREATE TABLE
		// says the order), so they are compared as a set and read by name.
		wantCols, want := read(r.src, "SELECT * FROM "+table+" ORDER BY id")
		gotCols, _ := read(ddb, "SELECT * FROM "+src+" LIMIT 0")
		a, b := slices.Clone(gotCols), slices.Clone(wantCols)
		slices.Sort(a)
		slices.Sort(b)
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("%s: the snapshot has the columns %v and the source %v", table, gotCols, wantCols)
		}
		_, got := read(ddb, "SELECT \""+strings.Join(wantCols, "\", \"")+"\" FROM "+src+" ORDER BY id")
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the snapshot holds %d rows and the source %d, or their values differ:\n%v\n%v", table, len(got), len(want), got, want)
		}
	}
}

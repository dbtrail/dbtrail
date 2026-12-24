//go:build integration

package consoleapp

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE that changes no column, then one ordinary update: the
// snapshot stores the definition capture recorded, and the rows stay the
// source's (#3757). The four statements of the issue, with and without table
// deltas, end to end: the real mydumper, capture and fold.
func TestIntegrationUpdateStoresRecordedDefinition_3757(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		name := "rewrite"
		if deltas {
			name = "table deltas"
		}
		t.Run(name, func(t *testing.T) {
			r := newRereadRig(t)
			r.req.TableDeltas = deltas
			// What mydumper wrote before each statement, which a restore
			// loads with it (the session's character set).
			heads := map[string]string{}
			for _, table := range rereadRigTables {
				heads[table] = statementHead3757(t, footer3757(t, r, table))
			}
			steps := []struct {
				stmt, table, want string
				write             bool
			}{
				{"ALTER TABLE orders ALTER COLUMN val SET DEFAULT 'dflt'", "orders", "DEFAULT 'dflt'", false},
				{"ALTER TABLE items ADD INDEX ix_n (n)", "items", "KEY `ix_n`", true},
				{"ALTER TABLE plain MODIFY n INT NOT NULL DEFAULT 7", "plain", "DEFAULT '7'", false},
				{"ALTER TABLE items ADD CONSTRAINT fk_items_orders FOREIGN KEY (id) REFERENCES orders (id) ON DELETE CASCADE", "items", "FOREIGN KEY", true},
				// A column added (#3520) is filled in, and the definition
				// stored is the one the source has, not one put together.
				{"ALTER TABLE orders ADD COLUMN m INT NOT NULL DEFAULT 5 COMMENT 'from the source'", "orders", "COMMENT 'from the source'", true},
			}
			for _, s := range steps {
				testutil.MustExec(t, r.src, s.stmt)
				if s.write {
					testutil.MustExec(t, r.src, "UPDATE "+s.table+" SET val = 'after' WHERE id = 3")
				}
				r.captured(t)
				waitReadSaved3757(t, r)
				if st := r.refresh(r.req); st.State != "succeeded" {
					t.Fatalf("%s: the update: %q (%s)", s.stmt, st.State, st.LastError)
				}
				def := footer3757(t, r, s.table)
				if !strings.Contains(def, s.want) {
					t.Fatalf("%s: the snapshot's definition of %s lacks %q:\n%s", s.stmt, s.table, s.want, def)
				}
				if head := statementHead3757(t, def); head != heads[s.table] {
					t.Fatalf("%s: what the schema file holds before the statement changed from %q to %q", s.stmt, heads[s.table], head)
				}
				if !strings.HasSuffix(def, ";\n") {
					t.Fatalf("%s: the statement does not end the way a restore reads it:\n%s", s.stmt, def)
				}
				// The statement is one the server runs.
				stmt := strings.TrimSuffix(def[len(heads[s.table]):], ";\n")
				copyName := s.table + "_restored"
				// A foreign key's name is the schema's, so the copy's is another.
				stmt = strings.ReplaceAll(stmt, "CONSTRAINT `", "CONSTRAINT `restored_")
				testutil.MustExec(t, r.src, strings.Replace(stmt, "CREATE TABLE `"+s.table+"`", "CREATE TABLE `"+copyName+"`", 1))
				testutil.MustExec(t, r.src, "DROP TABLE "+copyName)
				r.wantSource(t)
			}
			// The definition stays when a later update has nothing new for it.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later' WHERE id = 4")
			r.captured(t)
			if st := r.refresh(r.req); st.State != "succeeded" {
				t.Fatalf("the update after: %q (%s)", st.State, st.LastError)
			}
			if def := footer3757(t, r, "items"); !strings.Contains(def, "KEY `ix_n`") || !strings.Contains(def, "FOREIGN KEY") {
				t.Fatalf("the update after lost the stored definition of items:\n%s", def)
			}
			r.wantSource(t)
		})
	}
}

// footer3757 is the CREATE TABLE the newest snapshot stores for table.
func footer3757(t *testing.T, r *rereadRig, table string) string {
	t.Helper()
	p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, table, time.Now().UTC().Add(time.Minute))
	if err != nil {
		t.Fatalf("FindBaseline(%s): %v", table, err)
	}
	meta, err := baseline.ReadParquetMetadata(p)
	if err != nil {
		t.Fatal(err)
	}
	return meta.CreateTableSQL
}

// statementHead3757 is what a schema file holds before its CREATE TABLE.
func statementHead3757(t *testing.T, def string) string {
	t.Helper()
	i := strings.Index(def, "CREATE TABLE `")
	if i < 0 {
		t.Fatalf("no CREATE TABLE in:\n%s", def)
	}
	return def[:i]
}

// waitReadSaved3757 waits until capture has saved a position past every
// definition it recorded for the rig's source. The test MySQL is shared, so
// the server is well ahead of the statement when capture reads it, and an
// update right away leaves the definition for the next one (which the retry
// test covers): this makes the update after a statement the one that uses it.
func waitReadSaved3757(t *testing.T, r *rereadRig) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		var n int
		err := r.index.QueryRow(`SELECT COUNT(*) FROM schema_changes sc JOIN stream_state ss ON ss.id = 1
			WHERE sc.schema_name = ? AND sc.table_definition IS NOT NULL
			  AND (sc.definition_read_file > ss.binlog_file
			    OR (sc.definition_read_file = ss.binlog_file AND sc.definition_read_pos > ss.binlog_position))`, r.srcName).Scan(&n)
		if err == nil && n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("capture did not save a position past the definitions it read (%d left, %v)", n, err)
		}
	}
}

// A definition one update leaves out for a passing reason is used by a later
// one: the update publishes past the statement, and the file's definition
// floor stays before it. Capture behind is played by moving the recorded read
// past where capture is.
func TestIntegrationUpdateRetriesARecordedDefinition_3757(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		name := "rewrite"
		if deltas {
			name = "table deltas"
		}
		t.Run(name, func(t *testing.T) {
			r := newRereadRig(t)
			r.req.TableDeltas = deltas
			testutil.MustExec(t, r.src, "ALTER TABLE items ADD INDEX ix_later (n)")
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'after' WHERE id = 3")
			r.captured(t)
			waitReadSaved3757(t, r)
			const ahead = 1 << 40
			testutil.MustExec(t, r.index, "UPDATE schema_changes SET definition_read_pos = definition_read_pos + ? WHERE schema_name = ? AND table_name = 'items' AND table_definition IS NOT NULL", ahead, r.srcName)
			if st := r.refresh(r.req); st.State != "succeeded" {
				t.Fatalf("the update capture is behind for: %q (%s)", st.State, st.LastError)
			}
			if def := footer3757(t, r, "items"); strings.Contains(def, "ix_later") {
				t.Fatalf("stored while capture was behind the read:\n%s", def)
			}
			r.wantSource(t)

			testutil.MustExec(t, r.index, "UPDATE schema_changes SET definition_read_pos = definition_read_pos - ? WHERE schema_name = ? AND table_name = 'items' AND table_definition IS NOT NULL", ahead, r.srcName)
			testutil.MustExec(t, r.src, "UPDATE items SET val = 'later' WHERE id = 4")
			r.captured(t)
			waitReadSaved3757(t, r)
			if st := r.refresh(r.req); st.State != "succeeded" {
				t.Fatalf("the next update: %q (%s)", st.State, st.LastError)
			}
			if def := footer3757(t, r, "items"); !strings.Contains(def, "KEY `ix_later`") {
				t.Fatalf("the next update did not store the definition left out before:\n%s", def)
			}
			r.wantSource(t)
		})
	}
}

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
			steps := []struct {
				stmt, table, want string
				write             bool
			}{
				{"ALTER TABLE orders ALTER COLUMN val SET DEFAULT 'dflt'", "orders", "DEFAULT 'dflt'", false},
				{"ALTER TABLE items ADD INDEX ix_n (n)", "items", "KEY `ix_n`", true},
				{"ALTER TABLE plain MODIFY n INT NOT NULL DEFAULT 7", "plain", "DEFAULT '7'", false},
				{"ALTER TABLE items ADD CONSTRAINT fk_items_orders FOREIGN KEY (id) REFERENCES orders (id) ON DELETE CASCADE", "items", "FOREIGN KEY", true},
			}
			for _, s := range steps {
				testutil.MustExec(t, r.src, s.stmt)
				if s.write {
					testutil.MustExec(t, r.src, "UPDATE "+s.table+" SET val = 'after' WHERE id = 3")
				}
				r.captured(t)
				if st := r.refresh(r.req); st.State != "succeeded" {
					t.Fatalf("%s: the update: %q (%s)", s.stmt, st.State, st.LastError)
				}
				p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, s.table, time.Now().UTC().Add(time.Minute))
				if err != nil {
					t.Fatalf("FindBaseline(%s): %v", s.table, err)
				}
				meta, err := baseline.ReadParquetMetadata(p)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(meta.CreateTableSQL, s.want) {
					t.Fatalf("%s: the snapshot's definition of %s lacks %q:\n%s", s.stmt, s.table, s.want, meta.CreateTableSQL)
				}
				r.wantSource(t)
			}
			// The index stays when a later update has nothing new for it.
			testutil.MustExec(t, r.src, "UPDATE orders SET val = 'later' WHERE id = 4")
			r.captured(t)
			if st := r.refresh(r.req); st.State != "succeeded" {
				t.Fatalf("the update after: %q (%s)", st.State, st.LastError)
			}
			p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, "items", time.Now().UTC().Add(time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			meta, err := baseline.ReadParquetMetadata(p)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(meta.CreateTableSQL, "KEY `ix_n`") || !strings.Contains(meta.CreateTableSQL, "FOREIGN KEY") {
				t.Fatalf("the update after lost the stored definition of items:\n%s", meta.CreateTableSQL)
			}
			r.wantSource(t)
		})
	}
}

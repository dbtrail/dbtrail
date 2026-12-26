//go:build integration

package reconstruct_test

import (
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A MariaDB source gets the same updates as a MySQL one (#3749): a window
// whose recorded ALTER TABLE only adds columns, only drops them, only
// renames them or only widens them publishes the table from the previous
// copy. The same windows as the MySQL tests, with the capture's flavor
// MariaDB; the end-to-end test against a MariaDB server is consoleapp's
// TestIntegrationMariaDBUpdateAppliesColumnChanges_3749.
func TestFold_mariadbSourceColumnChanges_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name string
		fold func(t *testing.T) *fold3520
		// column is one the published table has, gone is one it has not.
		column, gone string
	}{
		{"added", func(t *testing.T) *fold3520 { f := newFold3520(t); seedWindow3520(t, f); return f }, "flag", ""},
		{"dropped", func(t *testing.T) *fold3520 { f := newFold3749(t, orders3749Create); seedWindow3749(t, f); return f }, "status", "flag"},
		{"renamed", func(t *testing.T) *fold3520 { f := newFold3749(t, orders3749Create); seedRename3749(t, f); return f }, "", "flag"},
		{"widened", func(t *testing.T) *fold3520 { f := newFold3749(t, orders3749Create); seedWiden3749(t, f); return f }, "flag", ""},
	} {
		for _, deltas := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: "/deltas_off", true: "/deltas_on"}[deltas], func(t *testing.T) {
				f := tc.fold(t)
				testutil.MustExec(t, f.db, `UPDATE stream_state SET flavor = 'mariadb' WHERE id = 1`)
				_, failures, err := f.run(t, 30*time.Minute, deltas)
				if err != nil || len(failures) > 0 {
					t.Fatalf("the update: err=%v failures=%+v", err, failures)
				}
				_, columns, _ := stateOf3749(t, f, 30*time.Minute, "id")
				has := func(name string) bool {
					for _, c := range columns {
						if c == name {
							return true
						}
					}
					return false
				}
				if tc.column != "" && !has(tc.column) {
					t.Errorf("the copy's columns = %v, want %s among them", columns, tc.column)
				}
				if tc.gone != "" && has(tc.gone) {
					t.Errorf("the copy's columns = %v, want no %s", columns, tc.gone)
				}
			})
		}
	}
}

package consoleapp

import (
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A statement of the PostgreSQL router with 2 GB of SQL memory has a ceiling
// of 3 GB; one of the MySQL router keeps 2.5.
func TestPGWorkerSpillRoom_3446(t *testing.T) {
	t.Cleanup(func() { console.EnablePostgresTails(false) })
	per, err := pgMemoryPerSlot("2048MiB")
	if err != nil || per+pgWorkerSpillRoom != 3<<30 {
		t.Errorf("%d and %v, want 3 GiB", per+pgWorkerSpillRoom, err)
	}
	if c, err := sqlsandbox.CeilingBytes("2048MiB"); err != nil || c != per {
		t.Errorf("CeilingBytes %d, %v; pgMemoryPerSlot counts %d", c, err, per)
	}
	for name, tc := range map[string]struct {
		make func(st routerSettings, pool console.SQLPool) (*console.Server, *sqlsandbox.Runner, error)
		st   routerSettings
		want int64
	}{
		"PostgreSQL": {newPGRouterConsole, pgSharedSettings(pgRouterSettings{}), 512 << 20},
		"MySQL":      {newRouterConsole, routerSettings{}, 0},
	} {
		tc.st.ServersFile = filepath.Join(t.TempDir(), "servers.yaml")
		_, r, err := tc.make(tc.st, console.SQLPool{Workers: 2, Threads: 1})
		if err != nil {
			t.Fatal(err)
		}
		if r.SpillRoom() != tc.want {
			t.Errorf("%s: spill room %d, want %d", name, r.SpillRoom(), tc.want)
		}
		r.Close()
	}
}

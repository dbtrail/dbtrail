package console

import (
	"net/http"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Who gets DuckDB's spatial extension: a statement in the copy's own dialect
// on a MySQL or MariaDB server, and nobody else. The MySQL port's client
// writes MySQL, and would get DuckDB's answer under a name MySQL has.
func TestSQLSpatial(t *testing.T) {
	const file = "/var/lib/dbtrail-duckdb/v1.5.6/linux_arm64/spatial.duckdb_extension"
	found := duckdbext.Result{Name: "spatial", State: duckdbext.StateFound, Path: file, From: duckdbext.FromSystem}
	missing := duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: file, From: duckdbext.FromSystem}
	unknown := duckdbext.Result{Name: "spatial", State: duckdbext.StateUnknown, Reason: "HOME is not set"}

	calls := 0
	s := &Server{}
	probe := func(r duckdbext.Result) {
		s.spatialProbe = func() duckdbext.Result { calls++; return r }
	}

	probe(found)
	if got := s.sqlSpatial(sqlsandbox.Session{}); got != (sqlsandbox.SpatialExtension{File: file}) {
		t.Errorf("the copy's dialect, file found: %+v", got)
	}
	if got := s.sqlSpatial(sqlsandbox.Session{TimeZone: "Etc/GMT-3", SelectLimit: 10}); got.File != file {
		t.Errorf("a session with a zone and a limit is still the copy's dialect: %+v", got)
	}
	if got := s.sqlSpatial(sqlsandbox.Session{MySQLClock: true, MySQLText: true, StrictStar: true, MySQLSpatial: true}); got.File != file {
		t.Errorf("a routed statement whose spatial calls are the copy's macros (#3711): %+v", got)
	}
	if why := (&SQLOnCopy{s: s}).SpatialUnready(); why != "" {
		t.Errorf("SpatialUnready with the file found: %q", why)
	}
	calls = 0
	for name, sess := range map[string]sqlsandbox.Session{
		"the MySQL port":      {MySQLClock: true, MySQLText: true},
		"the port, routed":    {MySQLClock: true, MySQLText: true, StrictStar: true},
		"a PostgreSQL source": {PostgresRules: true},
	} {
		if got := s.sqlSpatial(sess); got != (sqlsandbox.SpatialExtension{}) {
			t.Errorf("%s: %+v, want nothing", name, got)
		}
	}
	if calls != 0 {
		t.Errorf("the file was looked for %d times for sessions that never load it", calls)
	}

	for _, r := range []duckdbext.Result{missing, unknown} {
		probe(r)
		got := s.sqlSpatial(sqlsandbox.Session{})
		if got.File != "" || got.Unavailable != r.Summary() || got.Unavailable == "" {
			t.Errorf("%s: %+v, want the reason doctor prints (%q)", r.State, got, r.Summary())
		}
		if why := (&SQLOnCopy{s: s}).SpatialUnready(); why != r.Summary() {
			t.Errorf("%s: SpatialUnready = %q, want what doctor prints (%q)", r.State, why, r.Summary())
		}
	}

	// A Server made without a probe looks with the default one, and says
	// something either way.
	s.spatialProbe = nil
	if got := s.sqlSpatial(sqlsandbox.Session{}); got == (sqlsandbox.SpatialExtension{}) {
		t.Error("the default probe gave neither a file nor a reason")
	}
}

// The SQL card's statement reaches the worker with the extension's file, as
// the probe found it.
func TestSQLAPI_jobCarriesTheSpatialExtension(t *testing.T) {
	runner := &fakeSQLRunner{res: oneRowResult()}
	f := newSQLFixture(t, runner, true)
	s := f.s
	const file = "/x/v1.5.6/linux_arm64/spatial.duckdb_extension"
	s.spatialProbe = func() duckdbext.Result {
		return duckdbext.Result{Name: "spatial", State: duckdbext.StateFound, Path: file, From: duckdbext.FromSystem}
	}
	if w := f.post(t, `{"sql":"SELECT id FROM shop.orders"}`); w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if got := runner.last(t).Spatial; got != (sqlsandbox.SpatialExtension{File: file}) {
		t.Errorf("the job's Spatial = %+v", got)
	}
}

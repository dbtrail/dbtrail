package console

import (
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// sqlSpatial is DuckDB's spatial extension for a statement run under sess
// (#3710): its file when it is on this machine and built for this engine,
// why not otherwise, and nothing for a statement written in a source's
// dialect.
//
// Only a statement written in the copy's own dialect gets it: the SQL card
// and the MCP sql tool, on a server whose source is MySQL or MariaDB. The
// MySQL port's client writes MySQL (Session.MySQLClock), and the functions
// the extension would add are DuckDB's, with DuckDB's answers under names
// MySQL has too; until each is checked against the source, that client's
// spatial statements stay on the source (readrouter's vetoSpatial) and the
// ones the port runs here keep failing as they do now. A server whose source
// is PostgreSQL (Session.PostgresRules) is left as it is for the same reason.
//
// The file is looked for on every statement, never remembered: the probe is
// a few stats and 512 bytes read, and an extension installed while the
// console runs is used without a restart.
func (s *Server) sqlSpatial(sess sqlsandbox.Session) sqlsandbox.SpatialExtension {
	if sess.MySQLClock || sess.PostgresRules {
		return sqlsandbox.SpatialExtension{}
	}
	probe := s.spatialProbe
	if probe == nil {
		probe = defaultSpatialProbe
	}
	r := probe()
	if r.State == duckdbext.StateFound {
		return sqlsandbox.SpatialExtension{File: r.Path}
	}
	return sqlsandbox.SpatialExtension{Unavailable: r.Summary()}
}

// defaultSpatialProbe is the probe of a Server made without
// Config.SpatialProbe: the folder from the environment variable, the shared
// folder or the home folder, with no line of dbtrail.cnf to name.
func defaultSpatialProbe() duckdbext.Result {
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify()})
}

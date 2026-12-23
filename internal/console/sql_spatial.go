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
// MySQL has too. The one exception is a statement whose spatial calls the
// routing port wrote as the copy's own macros, each checked against MySQL
// (Session.MySQLSpatial, #3711); any other the port runs here keeps failing
// for want of the function. A server whose source
// is PostgreSQL (Session.PostgresRules) is left as it is for the same reason.
//
// The file is looked for on every statement, never remembered: the probe is
// a few stats and 512 bytes read, and an extension installed while the
// console runs is used without a restart.
func (s *Server) sqlSpatial(sess sqlsandbox.Session) sqlsandbox.SpatialExtension {
	if sess.MySQLClock && !sess.MySQLSpatial || sess.PostgresRules {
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

// SpatialUnready is why DuckDB's spatial extension cannot be used here, in the
// words doctor prints (not installed, built for another version, not
// readable), or "" when it can: without it the routing port sends the source a
// statement whose spatial calls need it.
func (q *SQLOnCopy) SpatialUnready() string {
	return q.s.sqlSpatial(sqlsandbox.Session{}).Unavailable
}

// defaultSpatialProbe is the probe of a Server made without
// Config.SpatialProbe: the folder from the environment variable, the shared
// folder or the home folder, with no line of dbtrail.cnf to name.
func defaultSpatialProbe() duckdbext.Result {
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify()})
}

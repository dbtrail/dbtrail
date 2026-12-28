package console

import "log/slog"

// pgPortWhere is where a PostgreSQL client connects once the port for SQL
// clients is on: the PostgreSQL router, which follows the same saved switch
// as the MySQL router and listens on 5433 unless it was given another
// address, which this process does not know.
const pgPortWhere = "5433, unless the PostgreSQL router was given another"

// SQLPortFamilies reports which families the servers this console reads
// belong to (#3611): mysql for a MySQL or MariaDB registry entry, or for the
// server given on the command line, which has no saved family; pg for a
// PostgreSQL registry entry. With no server at all, the family the
// installation was made for (Config.Family, #3870), and both false when that
// was not said: a new PostgreSQL installation is not told about a MySQL port.
func (s *Server) SQLPortFamilies() (mysql, pg bool) {
	if s.cm == nil {
		return false, false
	}
	if s.cm.reg != nil {
		for _, e := range s.cm.reg.List() {
			if e.IsPostgres() {
				pg = true
			} else {
				mysql = true
			}
		}
	}
	if s.cm.bootSelectable() {
		mysql = true
	}
	if !mysql && !pg {
		return s.madeFor == FamilyMySQL, s.madeFor == FamilyPostgres
	}
	return mysql, pg
}

// sqlPortName is what the console's log lines call the port for SQL clients
// (#3611): the PostgreSQL port when every server is a PostgreSQL one, the
// neutral name when a server given on the command line, whose family is not
// saved, sits beside PostgreSQL ones (an installation serves one family), and
// the MySQL port otherwise, which is also what it was called before
// PostgreSQL servers.
func (s *Server) sqlPortName() string {
	return sqlPortNameFor(s.SQLPortFamilies())
}

func sqlPortNameFor(mysql, pg bool) string {
	switch {
	case pg && mysql:
		return "the port for SQL clients"
	case pg:
		return "the PostgreSQL port"
	default:
		return "the MySQL port"
	}
}

// sqlPortWhereAttrs is where the port listens, as log attributes: the MySQL
// router's saved address when a MySQL-family server reads it, and the
// PostgreSQL router's port when a PostgreSQL server does. A PostgreSQL-only
// installation is never told the MySQL router's address.
func (s *Server) sqlPortWhereAttrs(listen string) []any {
	mysql, pg := s.SQLPortFamilies()
	var out []any
	if mysql || !pg {
		out = append(out, slog.String("listen", listen))
	}
	if pg {
		out = append(out, slog.String("postgresql_port", pgPortWhere))
	}
	return out
}

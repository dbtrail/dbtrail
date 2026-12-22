package cli

import (
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
)

// ProbeSpatial is where DuckDB's spatial extension file is on this machine
// and whether it could be loaded (#3683). It is the one answer doctor,
// status and the console's SQL worker go by (#3710), so none of them can say
// something else about the same file. The folder's origin is named the way
// the rest of the program names a setting's, so a value from dbtrail.cnf is
// reported as that line of the file.
func ProbeSpatial() duckdbext.Result {
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify(), DirOrigin: spatialDirOrigin()})
}

// spatialDirOrigin is Origin, plus the line of dbtrail.cnf when that line is
// empty ("duckdb-extension-dir =", or only a comment after it): Origin says
// nothing for an empty value, and duckdbext then treats it as unset, which
// is right for an empty variable and wrong for a line somebody wrote; with
// the line named, duckdbext refuses it.
func spatialDirOrigin() string {
	if o := Origin(duckdbext.DirEnv); o != "" {
		return o
	}
	o, _ := OptionFileOrigin(duckdbext.DirEnv)
	return o
}

package cliapp

import (
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/duckdbext/engine"
)

// probeSpatial is what doctor and status say about DuckDB's spatial
// extension file on this machine (#3683). The folder's origin is named the
// way the rest of the program names a setting's, so a value from
// dbtrail.cnf is reported as that line of the file.
func probeSpatial() duckdbext.Result {
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify(), DirOrigin: spatialDirOrigin()})
}

// spatialDirOrigin is cli.Origin, plus the line of dbtrail.cnf when that
// line is empty ("duckdb-extension-dir =", or only a comment after it):
// cli.Origin says nothing for an empty value, and duckdbext then treats it
// as unset, which is right for an empty variable and wrong for a line
// somebody wrote; with the line named, duckdbext refuses it.
func spatialDirOrigin() string {
	if o := cli.Origin(duckdbext.DirEnv); o != "" {
		return o
	}
	o, _ := cli.OptionFileOrigin(duckdbext.DirEnv)
	return o
}

func init() {
	// The shared status command prints the section only when a binary asks:
	// this one does, bintrail-pg does not.
	cli.StatusExtensions = func() []duckdbext.Result { return []duckdbext.Result{probeSpatial()} }
}

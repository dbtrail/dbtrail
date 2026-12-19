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
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: engine.Identify(), DirOrigin: cli.Origin(duckdbext.DirEnv)})
}

func init() {
	// The shared status command prints the section only when a binary asks:
	// this one does, bintrail-pg does not.
	cli.StatusExtensions = func() []duckdbext.Result { return []duckdbext.Result{probeSpatial()} }
}
